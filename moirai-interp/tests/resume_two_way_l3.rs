//! NW.46 oracle (vault `spec/items/NW.46.md`), carried from the Detune line's
//! resume schedules (moirai-detune d300ea1) onto the model store: after a
//! one-sided pause, a resume brings every write to every replica without a
//! further write, and the extra exchange ends by itself.
//!
//! Three peer-mode `model_node` processes `a`, `b`, `c` on loopback, run as
//! the participants launcher runs them: `MOIRAI_TRANSPORT=zenoh`,
//! `ZENOH_ROUTER` naming the in-tree `moirai-router` on 127.0.0.1 and a
//! kernel-chosen port, `PEERS` empty, multicast scouting off (NW.16b's
//! `Spec::peer`). Every node hosts one log, the default log `LOG_ID`, given a
//! history on `a` before anything is paused, so no node asks for a state
//! transfer and the wire is quiet at rest.
//!
//! Ground truth never comes from the code under test:
//!
//! - what a node holds is read through its HTTP API (`/api/state`), as the
//!   class names written by hand here;
//! - what crosses the wire is read by a raw Zenoh observer this file opens
//!   itself, connected to every node's reported port and subscribed to the
//!   keys the transport puts frames on (`moirai/*/to/*/*`, `moirai/*/all/*`);
//!   each frame is classed by its JSON `type` and checked against the key
//!   shapes frozen from the Detune base commit `bde0510`.
//!
//! Scenarios, each on fresh processes:
//!
//! - `p0` (control, both sides): `b` pauses `a` and `a` pauses `b`; `b`
//!   writes `b1` and `a` writes `a1`; `a` resumes `b`, then `b` resumes
//!   `a`; nobody writes again. Each side asks the other, with no ask-back.
//! - `p1`: `b` posts `/api/pause-all` (nobody pauses `b`); `b` writes `b1`
//!   and `a` writes `a1`; `b` posts `/api/resume-all`; nobody writes again.
//! - `p2`: `b` posts `/api/pause/a` only; `b` writes `b1` (it reaches `c`),
//!   `a` writes `a1`; `b` posts `/api/resume/a`; nobody writes again.
//! - `p3`: `c` posts `/api/pause/b` only and writes `c1`, which reaches `a`
//!   alone; `a` posts `/api/pause/b` then `/api/resume/b` while `c` keeps `b`
//!   paused: `b` must get `c1` from `a`, a peer holding an operation it has
//!   not delivered that is not that peer's own. Then `c` resumes `b`.
//!
//! Every check prints one line `RESUME CHECK <scenario> <id> PASS|FAIL ...`;
//! `tests/nw46/gate.sh` counts them. A set-up failure prints
//! `RESUME HARNESS ERROR` and fails the test. Needs `model_node` and
//! `moirai-router` built (`MOIRAI_E2E_INTERP_NODE_BIN`, `MOIRAI_E2E_ROUTER_BIN`).
#![cfg(feature = "network")]

mod nw16a;
mod nw16b;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use moirai_interp::ModelOp;
use moirai_network::transport::TransportMessage;
use nw16a::{Cluster, node_binary, scratch, set};
use nw16b::Router;
use serde_json::Value;
use zenoh::sample::Sample;
use zenoh::{Session, Wait};

/// How long after the resume call returns every replica must hold every
/// write (DT.75's spec, section 6).
const CONVERGE_BOUND: Duration = Duration::from_secs(15);
/// Left after convergence (or after the bound ran out) before the resume
/// window closes, so that a late reply is still counted in it.
const AFTER: Duration = Duration::from_secs(5);
/// The rest window: no write anywhere, and no frame may cross the wire.
const REST: Duration = Duration::from_secs(30);
/// Left after the mesh and the history, before the observer starts.
const SETTLE: Duration = Duration::from_secs(3);
/// How long a state that must not change is watched during the pause.
const QUIET: Duration = Duration::from_secs(3);
/// The most `SyncRequest` frames, and separately the most `Batch` frames,
/// one resume may draw: a resume of all peers of one replica (p1), and a
/// resume of one peer (p2, p3). Twice what the exchange needs (DT.75's spec, section 3).
const RESUME_ALL_MAX: usize = 8;
const RESUME_ONE_MAX: usize = 4;

/// The frame types this run may put on the wire (the variants of
/// `TransportMessage` seen at `bde0510` in these scenarios).
const TYPES: [&str; 3] = ["Event", "Batch", "SyncRequest"];

/// The key shapes of each frame type, frozen from the base commit
/// `bde0510` (DT.75's spec, section 3, C-WIRE): the frame's keys, its message's keys,
/// the payload's variant and that variant's keys.
const SHAPES: [&str; 3] = [
    "Event{event} event{log_id,payload,resolver} payload{Event} Event{id,lamport,op,version}",
    "Batch{batch} batch{log_id,payload,resolver} payload{Batch} Batch{events,version}",
    "SyncRequest{since} since{log_id,payload,resolver} payload{Since} Since{except,version}",
];

// ---------------------------------------------------------------------------
// Checks
// ---------------------------------------------------------------------------

struct Checks {
    scenario: &'static str,
    failed: Vec<String>,
}

impl Checks {
    fn new(scenario: &'static str) -> Checks {
        Checks {
            scenario,
            failed: Vec::new(),
        }
    }

    fn check(&mut self, id: &str, result: Result<String, String>) {
        match result {
            Ok(detail) => println!("RESUME CHECK {} {id} PASS {detail}", self.scenario),
            Err(why) => {
                println!("RESUME CHECK {} {id} FAIL {why}", self.scenario);
                self.failed.push(id.to_string());
            }
        }
    }

    fn finish(self) {
        assert!(
            self.failed.is_empty(),
            "RESUME {}: failing checks {:?}",
            self.scenario,
            self.failed
        );
    }
}

/// The value, or a harness error naming `point`.
#[track_caller]
fn setup<T>(scenario: &str, point: &str, result: Result<T, String>) -> T {
    match result {
        Ok(value) => value,
        Err(why) => {
            println!("RESUME HARNESS ERROR {scenario} {point}: {why}");
            panic!("RESUME HARNESS ERROR {scenario} {point}: {why}");
        }
    }
}

// ---------------------------------------------------------------------------
// The observer
// ---------------------------------------------------------------------------

/// One frame seen on the wire.
#[derive(Clone, Debug)]
struct Frame {
    key: String,
    kind: String,
    shape: String,
    decodes: Result<(), String>,
    at: Instant,
}

impl Frame {
    /// `<sender>-><recipient>` for a `to` key, `<sender>->all` for `all`.
    fn route(&self) -> String {
        let parts: Vec<&str> = self.key.split('/').collect();
        match parts.as_slice() {
            ["moirai", _, "to", to, from] => format!("{from}->{to}"),
            ["moirai", _, "all", from] => format!("{from}->all"),
            _ => self.key.clone(),
        }
    }
}

fn keys(value: &Value) -> String {
    value
        .as_object()
        .map(|o| o.keys().cloned().collect::<Vec<_>>().join(","))
        .unwrap_or_else(|| "-".into())
}

/// The frame's keys, its message's keys, the payload's variant and that
/// variant's keys, as one line.
fn shape_of(value: &Value) -> String {
    let kind = value["type"].as_str().unwrap_or("?").to_string();
    let top: Vec<String> = value
        .as_object()
        .map(|o| o.keys().filter(|k| *k != "type").cloned().collect())
        .unwrap_or_default();
    let mut line = format!("{kind}{{{}}}", top.join(","));
    if let [inner] = top.as_slice() {
        let message = &value[inner.as_str()];
        line.push_str(&format!(" {inner}{{{}}}", keys(message)));
        let payload = &message["payload"];
        line.push_str(&format!(" payload{{{}}}", keys(payload)));
        if let Some(object) = payload.as_object()
            && let [(variant, body)] = object.iter().collect::<Vec<_>>().as_slice()
        {
            line.push_str(&format!(" {variant}{{{}}}", keys(body)));
        }
    }
    line
}

struct Observer {
    session: Session,
    seen: Arc<Mutex<Vec<Frame>>>,
    _subscribers: Vec<zenoh::pubsub::Subscriber<()>>,
}

impl Observer {
    /// A raw session dialling every node's reported port (`nw16a::raw_session`:
    /// peer mode, listening on nothing, multicast and gossip off), recording
    /// every frame put on a `to` or an `all` key.
    fn start(ports: &[u16]) -> Result<Observer, String> {
        let session = nw16a::raw_session(ports)?;
        let seen: Arc<Mutex<Vec<Frame>>> = Arc::default();
        let mut subscribers = Vec::new();
        for key in ["moirai/*/to/*/*", "moirai/*/all/*"] {
            let into = Arc::clone(&seen);
            let subscriber = session
                .declare_subscriber(key)
                .callback(move |sample: Sample| {
                    let bytes = sample.payload().to_bytes();
                    let parsed = serde_json::from_slice::<Value>(&bytes);
                    let (kind, shape) = match &parsed {
                        Ok(value) => (
                            value["type"].as_str().unwrap_or("untyped").to_string(),
                            shape_of(value),
                        ),
                        Err(_) => ("unparsed".to_string(), "unparsed".to_string()),
                    };
                    let decodes = serde_json::from_slice::<TransportMessage<ModelOp>>(&bytes)
                        .map(|_| ())
                        .map_err(|e| e.to_string());
                    into.lock().unwrap().push(Frame {
                        key: sample.key_expr().as_str().to_string(),
                        kind,
                        shape,
                        decodes,
                        at: Instant::now(),
                    });
                })
                .wait()
                .map_err(|e| format!("observer subscriber on {key}: {e}"))?;
            subscribers.push(subscriber);
        }
        Ok(Observer {
            session,
            seen,
            _subscribers: subscribers,
        })
    }

    fn frames(&self) -> Vec<Frame> {
        self.seen.lock().unwrap().clone()
    }

    fn between(&self, from: Instant, to: Instant) -> Vec<Frame> {
        self.frames()
            .into_iter()
            .filter(|f| f.at >= from && f.at < to)
            .collect()
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        let _ = self.session.close().wait();
    }
}

/// `type route` -> count, one line.
fn tally(frames: &[Frame]) -> String {
    let mut by: BTreeMap<String, usize> = BTreeMap::new();
    for f in frames {
        *by.entry(format!("{} {}", f.kind, f.route())).or_default() += 1;
    }
    format!("{by:?}")
}

fn count(frames: &[Frame], kind: &str) -> usize {
    frames.iter().filter(|f| f.kind == kind).count()
}

// ---------------------------------------------------------------------------
// The cluster
// ---------------------------------------------------------------------------

struct Run {
    // Field order is drop order: the nodes go before the router.
    cluster: Cluster,
    _router: Router,
}

const BASE: &str = "base";

/// Router, then `a`, `b`, `c` introduced by it, healthy, witnessed on Zenoh,
/// each listing the two others `Connected`; the default log installed and
/// one class `base` written on `a`, served by all three.
fn start(scenario: &'static str) -> Run {
    let binary = setup(scenario, "binary", node_binary());
    let scratch = setup(scenario, "scratch", scratch(&format!("resume-{scenario}")));
    let router = setup(scenario, "router", Router::start(&scratch, Some(0)));
    setup(scenario, "router", router.check_listening().map(|_| ()));
    let nodes = setup(
        scenario,
        "nodes",
        nw16b::peers(&binary, &scratch, &["a", "b", "c"], router.port),
    );
    let cluster = setup(
        scenario,
        "cluster",
        nw16b::cluster(&binary, &scratch, nodes, true),
    );
    setup(scenario, "mesh", cluster.await_mesh(&[0, 1, 2]));
    setup(
        scenario,
        "history",
        cluster.submit_default(0, &Cluster::default_install()),
    );
    setup(scenario, "history", write(&cluster, 0, BASE));
    for node in 0..3 {
        setup(
            scenario,
            "history",
            cluster.await_default_names(node, &set(&[BASE])),
        );
    }
    thread::sleep(SETTLE);
    Run {
        cluster,
        _router: router,
    }
}

/// A class named `name` written on `node`'s default log.
fn write(cluster: &Cluster, node: usize, name: &str) -> Result<(), String> {
    for op in nw16a::si01::Uml::new().named_class(0, name) {
        cluster.submit_default(node, &op)?;
    }
    Ok(())
}

fn ports(cluster: &Cluster) -> Vec<u16> {
    cluster.nodes.iter().map(|n| n.listen).collect()
}

/// Each `(node, peer, status)` read in `/api/peers`.
fn statuses(cluster: &Cluster, expected: &[(usize, &str, &str)]) -> Result<String, String> {
    let mut wrong = Vec::new();
    let mut read = Vec::new();
    for &(node, peer, status) in expected {
        let got = cluster.status_of(node, peer);
        read.push(format!("{} reads {peer} {got:?}", cluster.nodes[node].id));
        if got.as_deref() != Some(status) {
            wrong.push(format!(
                "{} reads {peer} {got:?}, not {status}",
                cluster.nodes[node].id
            ));
        }
    }
    if wrong.is_empty() {
        Ok(read.join("; "))
    } else {
        Err(wrong.join("; "))
    }
}

/// Each `(node, names)` served, waited for, then held for `QUIET`.
fn served_and_held(cluster: &Cluster, expected: &[(usize, &[&str])]) -> Result<String, String> {
    for &(node, names) in expected {
        cluster.await_default_names(node, &set(names))?;
    }
    let until = Instant::now() + QUIET;
    while Instant::now() < until {
        for &(node, names) in expected {
            let held = cluster.default_names(node)?;
            if held != set(names) {
                return Err(format!(
                    "{} serves {held:?} during the pause where {names:?} must hold",
                    cluster.nodes[node].id
                ));
            }
        }
        thread::sleep(nw16a::POLL);
    }
    Ok(expected
        .iter()
        .map(|(node, names)| format!("{} {names:?}", cluster.nodes[*node].id))
        .collect::<Vec<_>>()
        .join("; "))
}

/// Poll until every `(node, names)` is served, or `CONVERGE_BOUND` from
/// `since` runs out. Answers when each node first served its names (`None`
/// for one that never did) and what each served last.
fn converge(
    cluster: &Cluster,
    since: Instant,
    expected: &[(usize, &[&str])],
) -> (Vec<Option<Duration>>, Vec<String>) {
    let mut reached: Vec<Option<Duration>> = vec![None; expected.len()];
    let mut last: Vec<String> = vec![String::new(); expected.len()];
    let deadline = since + CONVERGE_BOUND;
    loop {
        for (i, &(node, names)) in expected.iter().enumerate() {
            if reached[i].is_some() {
                continue;
            }
            match cluster.default_names(node) {
                Ok(held) => {
                    if held == set(names) {
                        reached[i] = Some(since.elapsed());
                    }
                    last[i] = format!("{held:?}");
                }
                Err(why) => last[i] = why,
            }
        }
        if reached.iter().all(Option::is_some) || Instant::now() >= deadline {
            return (reached, last);
        }
        thread::sleep(nw16a::POLL);
    }
}

fn converged(
    cluster: &Cluster,
    expected: &[(usize, &[&str])],
    reached: &[Option<Duration>],
    last: &[String],
    only: &[usize],
) -> Result<String, String> {
    let mut lines = Vec::new();
    let mut missing = Vec::new();
    for (i, (node, names)) in expected.iter().enumerate() {
        if !only.contains(node) {
            continue;
        }
        let id = &cluster.nodes[*node].id;
        match reached[i] {
            Some(after) => lines.push(format!("{id} served {names:?} after {after:?}")),
            None => missing.push(format!(
                "{id} never served {names:?} within {CONVERGE_BOUND:?} of the resume, with no \
                 write after it; it served {}",
                last[i]
            )),
        }
    }
    if missing.is_empty() {
        Ok(lines.join("; "))
    } else {
        Err(missing.join("; "))
    }
}

/// The resume window's `SyncRequest` and `Batch` counts against `max`.
fn resume_traffic(frames: &[Frame], max: usize) -> Result<String, String> {
    let requests = count(frames, "SyncRequest");
    let batches = count(frames, "Batch");
    let line = format!(
        "{requests} SyncRequest and {batches} Batch frames in the resume window (at most {max} \
         each); {}",
        tally(frames)
    );
    if requests <= max && batches <= max {
        Ok(line)
    } else {
        Err(line)
    }
}

/// No frame at all in the rest window.
fn rest_traffic(frames: &[Frame]) -> Result<String, String> {
    if frames.is_empty() {
        Ok(format!("0 frames in {REST:?} with no write"))
    } else {
        Err(format!(
            "{} frames in {REST:?} with no write: {}",
            frames.len(),
            tally(frames)
        ))
    }
}

/// Every frame seen has a registered type and a frozen shape, and decodes.
fn wire(frames: &[Frame]) -> Result<String, String> {
    let mut wrong: BTreeSet<String> = BTreeSet::new();
    let mut shapes: BTreeSet<String> = BTreeSet::new();
    for f in frames {
        shapes.insert(f.shape.clone());
        if !TYPES.contains(&f.kind.as_str()) {
            wrong.insert(format!("type {} on {}", f.kind, f.key));
        }
        if !SHAPES.contains(&f.shape.as_str()) {
            wrong.insert(format!("shape `{}`", f.shape));
        }
        if let Err(why) = &f.decodes {
            wrong.insert(format!("a {} frame does not decode: {why}", f.kind));
        }
    }
    if frames.is_empty() {
        return Err("the observer saw no frame at all".into());
    }
    if wrong.is_empty() {
        Ok(format!("{} frames, shapes {shapes:?}", frames.len()))
    } else {
        Err(format!("{wrong:?}; shapes seen {shapes:?}"))
    }
}

/// A `SyncRequest` put on `to/<to>/<from>` in `frames`.
fn saw_request(frames: &[Frame], from: &str, to: &str) -> Result<String, String> {
    let route = format!("{from}->{to}");
    if frames
        .iter()
        .any(|f| f.kind == "SyncRequest" && f.route() == route)
    {
        Ok(format!("a SyncRequest {route} seen"))
    } else {
        Err(format!(
            "RESUME OBSERVER WITNESS: the resume makes {from} ask {to} for a sync, and the \
             observer saw no SyncRequest {route}; this run cannot count frames; seen: {}",
            tally(frames)
        ))
    }
}

/// The resume window's end, the rest window, and the three traffic checks.
#[allow(clippy::too_many_arguments)]
fn after_resume(
    checks: &mut Checks,
    observer: &Observer,
    resumed: Instant,
    done: Instant,
    max: usize,
    witness: (&str, &str),
    rest_start_extra: Option<Box<dyn FnOnce() -> Instant + '_>>,
) {
    let window_end = done.max(resumed) + AFTER;
    let now = Instant::now();
    if window_end > now {
        thread::sleep(window_end - now);
    }
    let window = observer.between(resumed, window_end);
    checks.check("R-OBSERVER", saw_request(&window, witness.0, witness.1));
    checks.check("B-RESUME", resume_traffic(&window, max));
    let rest_from = match rest_start_extra {
        Some(more) => more(),
        None => window_end,
    };
    thread::sleep(REST);
    let rest = observer.between(rest_from, rest_from + REST);
    checks.check("B-REST", rest_traffic(&rest));
}

// ---------------------------------------------------------------------------
// p0 (control): a and b pause each other, then resume each other
// ---------------------------------------------------------------------------

#[test]
fn p0_pause_on_both_sides_then_resume_both() {
    let scenario = "P0";
    let mut checks = Checks::new(scenario);
    let run = start(scenario);
    let c = &run.cluster;
    let observer = setup(scenario, "observer", Observer::start(&ports(c)));
    let observed_from = Instant::now();

    setup(scenario, "pause", c.control(1, "/api/pause/a"));
    setup(scenario, "pause", c.control(0, "/api/pause/b"));
    checks.check(
        "R-TWOSIDED",
        statuses(
            c,
            &[
                (1, "a", "Paused"),
                (0, "b", "Paused"),
                (2, "a", "Connected"),
                (2, "b", "Connected"),
            ],
        ),
    );
    setup(scenario, "write", write(c, 1, "b1"));
    setup(scenario, "write", write(c, 0, "a1"));
    checks.check(
        "R-GAP",
        served_and_held(
            c,
            &[
                (0, &[BASE, "a1"]),
                (1, &[BASE, "b1"]),
                (2, &[BASE, "a1", "b1"]),
            ],
        ),
    );

    // a's request waits in b's buffer until b resumes a, then both are answered.
    let resumed = Instant::now();
    setup(scenario, "resume", c.control(0, "/api/resume/b"));
    setup(scenario, "resume", c.control(1, "/api/resume/a"));
    let all: &[&str] = &[BASE, "a1", "b1"];
    let expected: [(usize, &[&str]); 3] = [(0, all), (1, all), (2, all)];
    let (reached, last) = converge(c, resumed, &expected);
    let done = Instant::now();
    checks.check(
        "A-CONVERGE",
        converged(c, &expected, &reached, &last, &[0, 1, 2]),
    );
    after_resume(
        &mut checks,
        &observer,
        resumed,
        done,
        RESUME_ALL_MAX,
        ("b", "a"),
        None,
    );
    checks.check(
        "C-WIRE",
        wire(&observer.between(observed_from, Instant::now())),
    );
    drop(observer);
    drop(run);
    checks.finish();
}

// ---------------------------------------------------------------------------
// p1: PauseAll on b alone
// ---------------------------------------------------------------------------

#[test]
fn p1_pause_all_on_one_replica_then_resume_all() {
    let scenario = "P1";
    let mut checks = Checks::new(scenario);
    let run = start(scenario);
    let c = &run.cluster;
    let observer = setup(scenario, "observer", Observer::start(&ports(c)));
    let observed_from = Instant::now();

    setup(scenario, "pause", c.control(1, "/api/pause-all"));
    checks.check(
        "R-ONESIDED",
        statuses(
            c,
            &[
                (1, "a", "Paused"),
                (1, "c", "Paused"),
                (0, "b", "Connected"),
                (2, "b", "Connected"),
            ],
        ),
    );
    setup(scenario, "write", write(c, 1, "b1"));
    setup(scenario, "write", write(c, 0, "a1"));
    checks.check(
        "R-GAP",
        served_and_held(
            c,
            &[(0, &[BASE, "a1"]), (1, &[BASE, "b1"]), (2, &[BASE, "a1"])],
        ),
    );

    let resumed = Instant::now();
    setup(scenario, "resume", c.control(1, "/api/resume-all"));
    let all: &[&str] = &[BASE, "a1", "b1"];
    let expected: [(usize, &[&str]); 3] = [(0, all), (1, all), (2, all)];
    let (reached, last) = converge(c, resumed, &expected);
    let done = Instant::now();
    checks.check(
        "A-CONVERGE",
        converged(c, &expected, &reached, &last, &[0, 1, 2]),
    );
    checks.check(
        "A-PULL",
        match reached[1] {
            Some(after) => Ok(format!("b served a1 (and b1) after {after:?}")),
            None => {
                let held = c.default_names(1).unwrap_or_default();
                if held.contains("a1") {
                    Ok(format!(
                        "b serves {held:?}: a1, written by a during the pause"
                    ))
                } else {
                    Err(format!(
                        "b serves {held:?}: a1, written by a during the pause, never reached b"
                    ))
                }
            }
        },
    );
    after_resume(
        &mut checks,
        &observer,
        resumed,
        done,
        RESUME_ALL_MAX,
        ("b", "a"),
        None,
    );
    checks.check(
        "C-WIRE",
        wire(&observer.between(observed_from, Instant::now())),
    );
    drop(observer);
    drop(run);
    checks.finish();
}

// ---------------------------------------------------------------------------
// p2: Pause of one peer on b alone
// ---------------------------------------------------------------------------

#[test]
fn p2_pause_one_peer_on_one_replica_then_resume_it() {
    let scenario = "P2";
    let mut checks = Checks::new(scenario);
    let run = start(scenario);
    let c = &run.cluster;
    let observer = setup(scenario, "observer", Observer::start(&ports(c)));
    let observed_from = Instant::now();

    setup(scenario, "pause", c.control(1, "/api/pause/a"));
    checks.check(
        "R-ONESIDED",
        statuses(
            c,
            &[
                (1, "a", "Paused"),
                (1, "c", "Connected"),
                (0, "b", "Connected"),
                (2, "b", "Connected"),
            ],
        ),
    );
    setup(scenario, "write", write(c, 1, "b1"));
    setup(scenario, "write", write(c, 0, "a1"));
    checks.check(
        "R-GAP",
        served_and_held(
            c,
            &[
                (0, &[BASE, "a1"]),
                (1, &[BASE, "b1"]),
                (2, &[BASE, "a1", "b1"]),
            ],
        ),
    );

    let resumed = Instant::now();
    setup(scenario, "resume", c.control(1, "/api/resume/a"));
    let all: &[&str] = &[BASE, "a1", "b1"];
    let expected: [(usize, &[&str]); 3] = [(0, all), (1, all), (2, all)];
    let (reached, last) = converge(c, resumed, &expected);
    let done = Instant::now();
    checks.check(
        "A-CONVERGE",
        converged(c, &expected, &reached, &last, &[0, 1, 2]),
    );
    checks.check(
        "A-PULL",
        match reached[1] {
            Some(after) => Ok(format!("b served a1 (and b1) after {after:?}")),
            None => {
                let held = c.default_names(1).unwrap_or_default();
                if held.contains("a1") {
                    Ok(format!(
                        "b serves {held:?}: a1, written by a during the pause"
                    ))
                } else {
                    Err(format!(
                        "b serves {held:?}: a1, written by a during the pause, never reached b"
                    ))
                }
            }
        },
    );
    after_resume(
        &mut checks,
        &observer,
        resumed,
        done,
        RESUME_ONE_MAX,
        ("b", "a"),
        None,
    );
    checks.check(
        "C-WIRE",
        wire(&observer.between(observed_from, Instant::now())),
    );
    drop(observer);
    drop(run);
    checks.finish();
}

// ---------------------------------------------------------------------------
// p3: a third party's operation, asked back from the peer that holds it
// ---------------------------------------------------------------------------

#[test]
fn p3_a_resume_brings_a_third_partys_write_held_by_the_peer() {
    let scenario = "P3";
    let mut checks = Checks::new(scenario);
    let run = start(scenario);
    let c = &run.cluster;
    let observer = setup(scenario, "observer", Observer::start(&ports(c)));
    let observed_from = Instant::now();

    setup(scenario, "pause", c.control(2, "/api/pause/b"));
    checks.check(
        "R-ONESIDED",
        statuses(
            c,
            &[
                (2, "b", "Paused"),
                (2, "a", "Connected"),
                (1, "c", "Connected"),
                (0, "b", "Connected"),
                (0, "c", "Connected"),
            ],
        ),
    );
    setup(scenario, "write", write(c, 2, "c1"));
    checks.check(
        "R-GAP",
        served_and_held(c, &[(0, &[BASE, "c1"]), (1, &[BASE]), (2, &[BASE, "c1"])]),
    );

    // a pauses b and resumes it at once: a's resume asks b for a sync with
    // a frontier that holds c1, which b has not delivered.
    setup(scenario, "pause", c.control(0, "/api/pause/b"));
    let resumed = Instant::now();
    setup(scenario, "resume", c.control(0, "/api/resume/b"));
    let expected: [(usize, &[&str]); 1] = [(1, &[BASE, "c1"])];
    let (reached, last) = converge(c, resumed, &expected);
    let done = Instant::now();
    let still = c.status_of(2, "b");
    checks.check(
        "A-RELAY",
        converged(c, &expected, &reached, &last, &[1]).and_then(|line| {
            if still.as_deref() == Some("Paused") {
                Ok(format!("{line}, while c still reads b Paused"))
            } else {
                Err(format!(
                    "c reads b {still:?} at the end of the bound, so c may have sent c1 itself"
                ))
            }
        }),
    );
    // c resumes b only after the resume window, so its own exchange falls
    // in neither the window nor the rest that follows it.
    after_resume(
        &mut checks,
        &observer,
        resumed,
        done,
        RESUME_ONE_MAX,
        ("a", "b"),
        Some(Box::new(|| {
            setup(scenario, "resume", c.control(2, "/api/resume/b"));
            thread::sleep(AFTER);
            Instant::now()
        })),
    );
    checks.check(
        "C-WIRE",
        wire(&observer.between(observed_from, Instant::now())),
    );
    drop(observer);
    drop(run);
    checks.finish();
}
