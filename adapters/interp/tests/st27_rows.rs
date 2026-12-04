//! ST.27 oracle (vault spec/items/ST.27.md), what the adapters hand to a recorder: every model
//! operation a replica delivered and every governance operation it placed, once, in the call that
//! did it, in an order in which a fresh replica can take them, and nothing else. No store here: the
//! recorder keeps the rows in a list. After each call "check" compares the list with the replica.

#[path = "nw31p/common.rs"]
mod nw31p;
#[path = "st27/replay.rs"]
mod replay;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, Principal, ReplicaKeypair};
use moirai_netstack::{Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{OpRow, Recorder, Row, governed, log_id, signed};
use moirai_netstack_interp::{factory, installed};
use nw31p::{LOG, OTHER, json, open_op, put};
use replay::*;
use serde_json::{Value, json as j};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Off,
    Lite,
    Signed,
}
use Mode::{Lite, Off, Signed};

const LOGS: [&str; 2] = [LOG, OTHER];
const GOVERNED: [Mode; 2] = [Lite, Signed];

fn key(who: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(&format!("st27-{who}"))
}

fn principal(mode: Mode, who: &str) -> Principal {
    match mode {
        Signed => key(who).public(),
        _ => Principal::new(who).expect("a principal"),
    }
}

fn id(mode: Mode, who: &str) -> String {
    match mode {
        Signed => key(who).public().display_id(),
        _ => who.to_string(),
    }
}

/// The session, founded by a.
fn genesis(mode: Mode) -> Option<GenesisCertificate> {
    match mode {
        Off => None,
        Lite => Some(GenesisCertificate::create_unsigned(principal(mode, "a"), "st27", Policy::default())),
        Signed => Some(GenesisCertificate::create(&key("a"), "st27", Policy::default())),
    }
}

#[derive(Clone, Default)]
struct Rows(Rc<RefCell<Vec<Row>>>);

impl Recorder for Rows {
    fn record(&self, row: Row) {
        self.0.borrow_mut().push(row);
    }
}

/// Every op any replica of a test wrote, by log, author and number.
type Truth = BTreeMap<(String, String, u64), Value>;

/// One node: two model logs on one member table, G when governed, and its recorder.
struct Node {
    mode: Mode,
    id: String,
    logs: Vec<Port>,
    gov: Option<Port>,
    rows: Rows,
    seen: usize,
    /// What each log held when it adopted a state.
    base: BTreeMap<String, Counts>,
}

fn open_with(mode: Mode, who: &str, members: &[&str], with_table: bool) -> Node {
    let rows = Rows::default();
    let me = id(mode, who);
    let mut members: Vec<String> = members.iter().map(|m| id(mode, m)).collect();
    if mode != Off {
        members = vec![me.clone()];
    }
    let mut inner = if with_table { installed(open_op()) } else { factory() };
    inner.record_to(Rc::new(rows.clone()));
    let genesis = genesis(mode);
    let glog = genesis.as_ref().map(|g| log_id(&g.session_id()));
    let mut f = match (mode, genesis) {
        (Signed, Some(genesis)) => signed(inner, genesis, key(who)),
        (_, genesis) => governed(inner, genesis),
    };
    f.record_to(Rc::new(rows.clone()));
    let logs = LOGS.map(|log| f.open(log, &me, &members)).into();
    let gov = glog.map(|glog| f.open(glog.as_str(), &me, &members));
    Node { mode, id: me, logs, gov, rows, seen: 0, base: BTreeMap::new() }
}

fn open(mode: Mode, who: &str, members: &[&str]) -> Node {
    open_with(mode, who, members, false)
}

impl Node {
    fn all(&self) -> Vec<Row> {
        self.rows.0.borrow().clone()
    }

    /// The op rows since the last check, as (log, author, seq).
    fn fresh(&self) -> Vec<OpRow> {
        let rows = self.rows.0.borrow();
        let op = |row: &Row| match row {
            Row::Op(op) => Some(op.clone()),
            _ => None,
        };
        rows[self.seen.min(rows.len())..].iter().filter_map(op).collect()
    }

    /// Every op G holds, predecessors first.
    fn gov_ops(&self) -> Vec<Value> {
        let gov = self.gov.as_ref().expect("G").gov().expect("G");
        let plane = gov.plane().read();
        let op = |op| serde_json::to_value(op).expect("JSON");
        plane.dag().ordered().into_iter().map(op).collect()
    }

    fn heads(&self) -> Vec<String> {
        let Some(gov) = &self.gov else { return Vec::new() };
        let view = gov.read_state();
        let heads = view["heads"].as_array().expect("heads");
        heads.iter().map(|h| h.as_str().expect("text").to_string()).collect()
    }

    /// The whole claim about the rows, after one call. Answers the new op rows' authors and numbers.
    fn check(&mut self, truth: &Truth, what: &str) -> Vec<(String, u64)> {
        let what = format!("{:?} {} after {what}", self.mode, self.id);
        let (fresh, all) = (self.fresh(), self.all());
        order(&all, &self.base).unwrap_or_else(|e| panic!("{what}: {e}"));
        let mut recorded: BTreeMap<String, Counts> = self.base.clone();
        let mut keys = BTreeSet::new();
        let mut members = BTreeSet::new();
        let mut placed = BTreeSet::new();
        for row in &all {
            match row {
                Row::Op(op) => {
                    assert!(keys.insert((&op.log, &op.author, op.seq)), "{what}: {}'s op {} twice", op.author, op.seq);
                    let last = recorded.entry(op.log.clone()).or_default().entry(op.author.clone()).or_default();
                    assert_eq!(op.seq, *last + 1, "{what}: {}'s numbers have a gap", op.author);
                    *last = op.seq;
                    let want = truth.get(&(op.log.clone(), op.author.clone(), op.seq));
                    assert_eq!(Some(&canon(&frame(op))), want, "{what}: the row of {}'s op {}", op.author, op.seq);
                    assert_eq!(op.local, op.author == self.id, "{what}: {}'s op {} local", op.author, op.seq);
                }
                Row::Member { id } => {
                    members.insert(id.clone());
                }
                Row::Gov { hash, .. } => {
                    placed.insert(hash.clone());
                }
                Row::State { .. } => unreachable!("order() refuses it"),
            }
        }
        for (log, port) in LOGS.iter().zip(&self.logs) {
            let got = recorded.remove(*log).unwrap_or_default();
            assert_eq!(got, delivered(port), "{what}: the rows of log {log} against what it delivered");
        }
        assert_eq!(recorded, BTreeMap::new(), "{what}: rows of a log not hosted");
        let table: BTreeSet<String> = self.logs.iter().flat_map(|port| port.members()).collect();
        assert_eq!(members, table, "{what}: member rows against the member table");
        if let Some(gov) = &self.gov {
            let dag: BTreeSet<String> = gov.gov().expect("G").plane().read().dag().ordered().iter().map(|op| op.hash().to_string()).collect();
            assert_eq!(placed, dag, "{what}: governance rows against G");
        }
        for op in &fresh {
            assert_eq!(sorted(&op.heads), sorted(&self.heads()), "{what}: heads of {}'s op {}", op.author, op.seq);
        }
        self.seen = all.len();
        fresh.iter().map(|op| (op.author.clone(), op.seq)).collect()
    }

    /// Submits without a check, and puts the op in the truth.
    fn write(&mut self, log: usize, op: Value, truth: &mut Truth) -> Opaque {
        let frame = self.logs[log].submit(op).unwrap_or_else(|e| panic!("set-up: {} refused its write: {e}", self.id));
        let (event, _) = event_of(&frame);
        let key = (LOGS[log].to_string(), self.id.clone(), event.id().seq() as u64);
        truth.insert(key, canon(&frame));
        frame
    }

    fn submit(&mut self, log: usize, key: &str, truth: &mut Truth) -> Opaque {
        let frame = self.write(log, json(&put(key, 'x')), truth);
        let seq = event_of(&frame).0.id().seq() as u64;
        let got = self.check(truth, &format!("its write {key}"));
        assert_eq!(got, [(self.id.clone(), seq)], "{} writes {key}: one row, in the call", self.id);
        frame
    }

    fn install(&mut self, log: usize, truth: &mut Truth) -> Opaque {
        let frame = self.write(log, json(&open_op()), truth);
        self.check(truth, "the opening op");
        frame
    }

    fn take(&mut self, log: usize, from: &str, body: &Opaque, truth: &Truth) -> Vec<(String, u64)> {
        let from = id(self.mode, from);
        let got = self.logs[log].apply_remote(&from, body.clone());
        if self.mode == Off {
            got.unwrap_or_else(|e| panic!("{} refused a body from {from}: {e}", self.id));
        }
        self.check(truth, &format!("a frame from {from}"))
    }

    fn gov_take(&mut self, body: &Opaque, truth: &Truth) -> Vec<(String, u64)> {
        let from = id(self.mode, "z");
        let gov = self.gov.as_mut().expect("G");
        gov.apply_remote(&from, body.clone()).expect("set-up: G takes the op");
        self.check(truth, "a governance frame")
    }

    fn decide(&mut self, op: GovOp, truth: &Truth) -> Opaque {
        let gov = self.gov.as_mut().expect("G");
        let body = gov.submit(serde_json::to_value(op).expect("JSON")).expect("set-up: the decision is taken");
        self.check(truth, "its own governance op");
        body
    }

    fn admit(&mut self, who: &str, truth: &Truth) -> Opaque {
        let principal = principal(self.mode, who);
        self.decide(GovOp::Approve { principal, role: Role::Member, credential: Credential::Human }, truth)
    }

    fn revoke(&mut self, who: &str, truth: &Truth) -> Opaque {
        let principal = principal(self.mode, who);
        self.decide(GovOp::Revoke { principal }, truth)
    }

    /// [held, fenced, refused] of the first log on G's read-out.
    fn admission(&self) -> [u64; 3] {
        let view = self.gov.as_ref().expect("G").read_state();
        ["held", "fenced", "refused"].map(|k| view["admission"][LOG][k].as_u64().expect("a count"))
    }

    fn keys(&self, log: usize) -> Vec<String> {
        match self.logs[log].read_state() {
            Value::Object(map) => map.keys().cloned().collect(),
            _ => Vec::new(),
        }
    }

    /// A fresh replica that takes the rows shows what this one shows.
    fn replays(&self) {
        let (logs, gov) = replay(genesis(self.mode), &self.all()).unwrap_or_else(|e| panic!("{:?} {}: {e}", self.mode, self.id));
        for (log, port) in LOGS.iter().zip(&self.logs) {
            if !delivered(port).is_empty() {
                assert_eq!(logs.get(*log), Some(&shown(port)), "{:?} {}: the replay of log {log}", self.mode, self.id);
            }
        }
        assert_eq!(gov, self.gov.as_ref().map(fold), "{:?} {}: the replay of G", self.mode, self.id);
    }
}

fn sorted(list: &[String]) -> Vec<String> {
    let mut list = list.to_vec();
    list.sort();
    list
}

fn ids(mode: Mode, list: &[(&str, u64)]) -> Vec<(String, u64)> {
    list.iter().map(|(who, seq)| (id(mode, who), *seq)).collect()
}

/// The answer of "donor" to "asker".
fn answer(donor: &mut Node, asker: &Node, log: usize) -> Opaque {
    donor.logs[log].ops_since(asker.logs[log].frontier()).expect("set-up: an answer")
}

/// The list of events of an answer, and their cuts when governed.
fn rotated(body: &Opaque, by: usize) -> Opaque {
    let mut body = body.clone();
    let payload = &mut body["payload"];
    let lists = match payload.get("Batch") {
        Some(_) => vec![&mut payload["Batch"]["events"]],
        None => {
            let [batch, cuts] = &mut payload["GovernedBatch"].as_array_mut().expect("a batch")[..] else {
                panic!("set-up: a governed batch is a batch and its cuts")
            };
            vec![&mut batch["events"], cuts]
        }
    };
    for list in lists {
        list.as_array_mut().expect("a list").rotate_left(by);
    }
    body
}

/// Nodes named "who", the first of which opened both logs; governed, it founded the session too and
/// admitted the others.
fn session(mode: Mode, who: &[&str], truth: &mut Truth) -> Vec<Node> {
    let mut nodes: Vec<Node> = who.iter().map(|w| open(mode, w, who)).collect();
    for node in &mut nodes {
        node.check(truth, "opening");
    }
    if mode != Off {
        for w in &who[1..] {
            let op = nodes[0].admit(w, truth);
            for node in &mut nodes[1..] {
                node.gov_take(&op, truth);
            }
        }
    }
    for log in 0..LOGS.len() {
        let opened = nodes[0].install(log, truth);
        for node in &mut nodes[1..] {
            node.take(log, who[0], &opened, truth);
        }
    }
    nodes
}

// ------------------------------------------------------------------ own operations

/// One row per op of a batch; no row for an op that is refused.
#[test]
fn st27_own_ops_are_recorded_in_the_call_that_makes_them() {
    for mode in [Off, Lite, Signed] {
        let mut truth = Truth::new();
        let mut a = open(mode, "a", &["a"]);
        a.check(&truth, "opening");
        assert!(a.logs[0].submit(json(&put("early", 'x'))).is_err(), "set-up: no table yet");
        assert_eq!(a.check(&truth, "a refused write"), [], "{mode:?}: a refused write");
        a.install(0, &mut truth);
        a.install(1, &mut truth);
        a.submit(0, "a1", &mut truth);
        a.submit(1, "a1", &mut truth);
        let ops = ["a2", "a3"].map(|k| json(&put(k, 'x'))).to_vec();
        let (done, error, frames) = a.logs[0].submit_batch(ops);
        assert_eq!((done, error), (2, None), "set-up");
        for frame in &frames {
            let seq = event_of(frame).0.id().seq() as u64;
            truth.insert((LOG.into(), a.id.clone(), seq), canon(frame));
        }
        assert_eq!(a.check(&truth, "a batch"), ids(mode, &[("a", 3), ("a", 4)]));
        a.replays();
    }
}

// ------------------------------------------------------------------ several delivered by one call

/// c's ops arrive in the order 3, 2, 1: nothing is recorded until c1 makes them deliverable.
#[test]
fn st27_ops_delivered_by_one_call_are_recorded_then_and_in_order() {
    for mode in [Off, Lite, Signed] {
        let mut truth = Truth::new();
        let mut nodes = session(mode, &["a", "b", "c"], &mut truth);
        let ops = ["c1", "c2", "c3"].map(|k| nodes[2].submit(0, k, &mut truth));
        for k in [2, 1] {
            assert_eq!(nodes[1].take(0, "c", &ops[k], &truth), [], "{mode:?}: c{} came before c1", k + 1);
        }
        assert_eq!(nodes[1].logs[0].progress().pending, 2, "{mode:?} set-up: two wait");
        let want = ids(mode, &[("c", 1), ("c", 2), ("c", 3)]);
        assert_eq!(nodes[1].take(0, "c", &ops[0], &truth), want, "{mode:?}");
        for body in &ops {
            assert_eq!(nodes[1].take(0, "c", body, &truth), [], "{mode:?}: a copy");
        }
        nodes[1].replays();
    }
}

/// An answer with everything two authors wrote, each after the other's, in every rotation.
#[test]
fn st27_an_answer_in_any_order_is_recorded_in_a_causal_one() {
    for mode in [Off, Lite, Signed] {
        let mut truth = Truth::new();
        let mut nodes = session(mode, &["a", "b", "c"], &mut truth);
        for round in 0..3 {
            let b = nodes[1].submit(0, &format!("b{round}"), &mut truth);
            nodes[2].take(0, "b", &b, &truth);
            let c = nodes[2].submit(0, &format!("c{round}"), &mut truth);
            nodes[1].take(0, "c", &c, &truth);
        }
        for by in 0..6 {
            let (mut d, body) = joined(mode, &mut nodes, &truth);
            let got = d.take(0, "b", &rotated(&body, by), &truth);
            assert_eq!(got.len(), 6, "{mode:?} {by}: all six");
            d.replays();
        }
    }
}

/// d, which holds the session's governance and the opening op, and b's answer with the six others.
fn joined(mode: Mode, nodes: &mut [Node], truth: &Truth) -> (Node, Opaque) {
    let mut d = open(mode, "d", &["a", "b", "c", "d"]);
    d.check(truth, "opening");
    if mode != Off {
        d.gov_take(&j!({ "ops": nodes[0].gov_ops() }), truth);
    }
    // a took nothing, so it still holds its opening op, which the others have folded.
    let opening = answer(&mut nodes[0], &d, 0);
    assert_eq!(d.take(0, "a", &opening, truth).len(), 1, "set-up: the opening op");
    let body = answer(&mut nodes[1], &d, 0);
    (d, body)
}

/// Governance off, two different ops hold c's number 2 and wait for c1. The row is the op that the
/// replica applied, read from its state.
#[test]
fn st27_off_the_row_is_the_copy_that_was_applied() {
    for later_first in [false, true] {
        let mut truth = Truth::new();
        let who = ["a", "b", "c"];
        let mut nodes = session(Off, &who, &mut truth);
        let mut twin = open(Off, "c", &who);
        let opened = answer(&mut nodes[0], &twin, 0);
        twin.take(0, "a", &opened, &truth);
        let c1 = nodes[2].submit(0, "c1", &mut truth);
        twin.logs[0].submit(json(&put("c1", 'x'))).expect("set-up");
        let real = nodes[2].submit(0, "real", &mut truth);
        let other = twin.logs[0].submit(json(&put("other", 'x'))).expect("set-up");
        let mut pair = [real, other];
        if later_first {
            pair.reverse();
        }
        for body in &pair {
            assert_eq!(nodes[1].take(0, "c", body, &truth), []);
        }
        let b = &mut nodes[1];
        b.logs[0].apply_remote("c", c1).expect("set-up");
        let applied = b.keys(0);
        let [real, other] = ["real", "other"].map(|k| applied.contains(&k.to_string()));
        assert!(real != other, "set-up: one of the two is applied: {applied:?}");
        if other {
            let frame = pair.iter().find(|f| f.to_string().contains("\"other\"")).expect("set-up");
            truth.insert((LOG.into(), "c".into(), 2), canon(frame));
        }
        assert_eq!(b.check(&truth, "c1"), ids(Off, &[("c", 1), ("c", 2)]));
        b.replays();
    }
}

/// Two members: the op that arrives is stable and folded in the call that delivers it.
#[test]
fn st27_off_an_op_folded_in_the_call_that_delivers_it_is_recorded() {
    let mut truth = Truth::new();
    let mut nodes = session(Off, &["a", "b"], &mut truth);
    for round in 0..4 {
        let (from, to) = (round % 2, 1 - round % 2);
        let body = nodes[from].submit(0, &format!("k{round}"), &mut truth);
        nodes[to].take(0, ["a", "b"][from], &body, &truth);
    }
    for node in &nodes {
        let stable = node.logs[0].model().expect("a model").model().tcsb().stability();
        assert!(stable.stable_prefix >= 3, "set-up: {} folded {}", node.id, stable.stable_prefix);
        node.replays();
    }
}

// ------------------------------------------------------------------ what is not recorded

/// A stale op, a repeat, an own op sent back, an own op this replica does not hold.
#[test]
fn st27_off_a_dropped_op_is_not_recorded() {
    let mut truth = Truth::new();
    let mut nodes = ["a", "b"].map(|w| open_with(Off, w, &["a", "b"], true));
    for round in 0..2 {
        for i in 0..2 {
            let body = nodes[i].submit(0, &format!("{i}{round}"), &mut truth);
            assert_eq!(nodes[1 - i].take(0, ["a", "b"][i], &body, &truth).len(), 1);
            assert_eq!(nodes[1 - i].take(0, ["a", "b"][i], &body, &truth), [], "a repeat");
            assert_eq!(nodes[i].take(0, ["b", "a"][i], &body, &truth), [], "an own op sent back");
        }
    }
    let mut c = open_with(Off, "c", &["a", "b", "c"], true);
    let c1 = c.submit(0, "c1", &mut truth);
    let a = &mut nodes[0];
    assert_eq!(a.take(0, "c", &c1, &truth), [], "a stale op");
    assert_eq!(a.logs[0].model().expect("a model").lost_ops()["total"], 1, "set-up: it was dropped");
    let mut again = open_with(Off, "a", &["a", "b"], true);
    let body = answer(&mut nodes[1], &c, 0);
    again.take(0, "b", &body, &truth);
    assert!(again.all().iter().all(|row| !matches!(row, Row::Op(op) if op.author == "a")), "an own op it does not hold");
}

/// Signed, an op without its signature; a stranger's op; an own op sent back, with or without a name
/// it holds; a refused op's later copy.
#[test]
fn st27_governed_a_refused_op_and_an_own_op_are_not_recorded() {
    for mode in GOVERNED {
        let mut truth = Truth::new();
        let mut nodes = session(mode, &["a", "b", "c"], &mut truth);
        let c1 = nodes[2].submit(0, "c1", &mut truth);
        if mode == Signed {
            let mut bare = c1.clone();
            bare["payload"]["Governed"][1].as_object_mut().expect("a cut").remove("signature").expect("set-up: signed");
            assert_eq!(nodes[1].take(0, "c", &bare, &truth), [], "an op without its signature");
            assert_eq!(nodes[1].admission(), [0, 0, 1], "set-up: it was refused");
        }
        assert_eq!(nodes[1].take(0, "c", &c1, &truth), ids(mode, &[("c", 1)]), "{mode:?}");
        assert_eq!(nodes[2].take(0, "b", &c1, &truth), [], "{mode:?}: an own op sent back");
        // c starts again empty, with the governance ops and the opening op only.
        let mut again = open(mode, "c", &["c"]);
        again.gov_take(&j!({ "ops": nodes[0].gov_ops() }), &truth);
        assert_eq!(again.take(0, "b", &c1, &truth), [], "{mode:?}: an own op it does not hold");
    }
}

// ------------------------------------------------------------------ recorded at delivery, not at arrival

/// d's op arrives at b before the governance op that admits d.
#[test]
fn st27_governed_a_held_op_is_recorded_when_it_is_released() {
    for mode in GOVERNED {
        let mut truth = Truth::new();
        let mut nodes = session(mode, &["a", "b"], &mut truth);
        let mut d = open(mode, "d", &["d"]);
        let opened = answer(&mut nodes[0], &d, 0);
        d.gov_take(&j!({ "ops": nodes[0].gov_ops() }), &truth);
        let admission = nodes[0].admit("d", &truth);
        d.gov_take(&admission, &truth);
        d.take(0, "a", &opened, &truth);
        let ops = ["d1", "d2"].map(|k| d.submit(0, k, &mut truth));
        for body in &ops {
            assert_eq!(nodes[1].take(0, "d", body, &truth), [], "{mode:?}: it is held");
        }
        assert_eq!(nodes[1].admission()[0], 2, "{mode:?} set-up: two are held");
        let at = nodes[1].all().len();
        let got = nodes[1].gov_take(&admission, &truth);
        assert_eq!(got, ids(mode, &[("d", 1), ("d", 2)]), "{mode:?}: released in the call that admits d");
        assert!(matches!(nodes[1].all()[at], Row::Gov { .. }), "{mode:?}: the governance op comes first");
        assert_eq!(nodes[1].gov_take(&admission, &truth), [], "{mode:?}: again");
        nodes[1].replays();
    }
}

/// c's c1 is fenced at b, which heard c's revoke first. a delivered c1 before it and wrote a1 after
/// c1: a1 lifts the fence, and c1 is recorded then, as a survivor.
#[test]
fn st27_governed_a_fenced_op_is_recorded_when_a_survivor_lifts_the_fence() {
    for mode in GOVERNED {
        let mut truth = Truth::new();
        let mut nodes = session(mode, &["a", "b", "c"], &mut truth);
        let c1 = nodes[2].submit(0, "c1", &mut truth);
        nodes[0].take(0, "c", &c1, &truth);
        let a1 = nodes[0].submit(0, "a1", &mut truth);
        let revocation = nodes[0].revoke("c", &truth);
        nodes[1].gov_take(&revocation, &truth);
        assert_eq!(nodes[1].take(0, "c", &c1, &truth), [], "{mode:?}: it is fenced");
        assert_eq!(nodes[1].admission()[..2], [1, 1], "{mode:?} set-up: it is fenced");
        nodes[1].logs[0].apply_remote(&id(mode, "a"), a1).expect("set-up: a1 is taken");
        let survived: Vec<(String, u64, bool)> = nodes[1].fresh().into_iter().map(|op| (op.author, op.seq, op.survived)).collect();
        let c_first = [(id(mode, "c"), 1, true), (id(mode, "a"), 2, false)];
        assert_eq!(survived, c_first, "{mode:?}: c1, then a1 that follows it");
        nodes[1].check(&truth, "a1");
        assert!(nodes[1].keys(0).contains(&"c1".to_string()), "{mode:?} set-up: c1 is delivered");
        nodes[1].replays();
    }
}

// ------------------------------------------------------------------ governance operations

/// b hears the second admission before the first: it is parked, and recorded when it is placed, after
/// the one it follows. A body that does not decode is refused. An import at a is recorded too.
#[test]
fn st27_governed_governance_ops_are_recorded_once_when_placed() {
    for mode in GOVERNED {
        let truth = Truth::new();
        let mut a = open(mode, "a", &["a"]);
        let mut b = open(mode, "b", &["b"]);
        a.check(&truth, "opening");
        b.check(&truth, "opening");
        let placed = |node: &Node| node.all().iter().filter(|row| matches!(row, Row::Gov { .. })).count();
        assert_eq!((placed(&a), placed(&b)), (1, 1), "{mode:?}: the genesis");
        let [one, two, three] = ["b", "c", "d"].map(|w| a.admit(w, &truth));
        assert_eq!(placed(&a), 4, "{mode:?}: an own decision is recorded in the call");
        b.gov_take(&two, &truth);
        assert_eq!(placed(&b), 1, "{mode:?}: a parked op is not recorded");
        b.gov_take(&one, &truth);
        assert_eq!(placed(&b), 3, "{mode:?}: both, when the first is placed");
        b.gov_take(&two, &truth);
        assert_eq!(placed(&b), 3, "{mode:?}: a copy");
        let gov = b.gov.as_mut().expect("G");
        gov.apply_remote("z", j!({ "ops": [{ "not": "an op" }] })).expect_err("set-up: refused");
        b.check(&truth, "a malformed governance op");
        let op = serde_json::from_value(three["ops"][0].clone()).expect("an op");
        let got = b.gov.as_ref().expect("G").gov().expect("G").import(op);
        assert_eq!(got["receipt"], "inserted", "set-up");
        b.check(&truth, "an import");
        assert_eq!(placed(&b), 4, "{mode:?}: an imported op");
        b.replays();
    }
}

// ------------------------------------------------------------------ members and adopted states

/// a's frame names a member b did not know: its member row comes before the row of a's op.
#[test]
fn st27_off_a_new_members_row_comes_before_the_ops_of_its_frame() {
    let mut truth = Truth::new();
    let mut a = open(Off, "a", &["a", "x", "b"]);
    let mut b = open(Off, "b", &["b", "a"]);
    b.check(&truth, "opening");
    let opened = a.install(0, &mut truth);
    let at = b.all().len();
    b.take(0, "a", &opened, &truth);
    let kinds: Vec<String> = b.all()[at..].iter().map(|row| match row {
        Row::Member { id } => format!("member {id}"),
        Row::Op(op) => format!("op {} {}", op.author, op.seq),
        other => format!("{other:?}"),
    }).collect();
    assert_eq!(kinds, ["member x", "op a 1"]);
}

/// d adopts a's state: the ops in it are no rows. What d delivers and writes afterward is.
#[test]
fn st27_an_adopted_state_is_no_row() {
    for mode in [Off, Lite, Signed] {
        let mut truth = Truth::new();
        let mut nodes = session(mode, &["a", "b", "d"], &mut truth);
        let mut d = open(mode, "d", &["d"]);
        if mode != Off {
            d.gov_take(&j!({ "ops": nodes[0].gov_ops() }), &truth);
        }
        for key in ["a1", "a2"] {
            let body = nodes[0].submit(0, key, &mut truth);
            nodes[1].take(0, "a", &body, &truth);
        }
        let (snapshot, log) = nodes[0].logs[0].state_transfer(&d.id.clone()).expect("set-up").expect("set-up: a state");
        d.logs[0].adopt_transfer(&nodes[0].id.clone(), snapshot, log).expect("set-up: adopted");
        d.base.insert(LOG.into(), delivered(&d.logs[0]));
        assert_eq!(d.base[LOG].values().sum::<u64>(), 3, "set-up: the opening op, a1 and a2");
        assert_eq!(d.check(&truth, "adopting"), []);
        let a3 = nodes[0].submit(0, "a3", &mut truth);
        assert_eq!(d.take(0, "a", &a3, &truth), ids(mode, &[("a", 4)]), "{mode:?}");
        d.submit(0, "d1", &mut truth);
        assert_eq!(d.check(&truth, "its write"), []);
    }
}

// ------------------------------------------------------------------ schedules

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % n
    }
}

/// Four nodes, two logs; the fourth, governed, is admitted in the middle of the run, so its ops are
/// held where that is not known yet. Frames come late, in any order, twice, back to their author, and
/// in pulled answers. Every call of every node is checked. At the end everyone holds everything, all
/// agree, and the rows of each replay to the same state.
fn schedules(mode: Mode, seeds: u64, least: [usize; 4]) {
    let who = ["a", "b", "c", "d"];
    // Calls that delivered two ops or more; frames back to their author; pulls; ops held at the gate.
    let mut met = [0; 4];
    for seed in 0..seeds {
        let mut rng = Rng(seed);
        let mut truth = Truth::new();
        let mut nodes = session(mode, if mode == Off { &who } else { &who[..3] }, &mut truth);
        let mut flying: Vec<(usize, usize, Option<usize>, Opaque)> = Vec::new();
        if mode != Off {
            let mut d = open(mode, "d", &["d"]);
            d.gov_take(&j!({ "ops": nodes[0].gov_ops() }), &truth);
            nodes.push(d);
            for log in 0..2 {
                let body = answer_between(&mut nodes, 0, 3, log);
                nodes[3].take(log, "a", &body, &truth);
            }
        }
        for step in 0..60 {
            let roll = rng.below(20);
            if mode != Off && step == 20 {
                let op = nodes[0].admit("d", &truth);
                nodes[3].gov_take(&op, &truth);
                flying.extend([1, 2].map(|to| (to, 0, None, op.clone())));
            } else if roll < 9 {
                let i = rng.below(if mode == Off || step > 20 { 4 } else { 3 });
                let log = rng.below(2);
                let body = nodes[i].submit(log, &format!("k{}", step % 7), &mut truth);
                for to in 0..4 {
                    flying.push((to, i, Some(log), body.clone()));
                }
            } else if roll < 17 && !flying.is_empty() {
                let k = rng.below(flying.len());
                let (to, from, log, body) = match rng.below(4) {
                    0 => flying[k].clone(),
                    _ => flying.swap_remove(k),
                };
                let got = match log {
                    Some(log) => nodes[to].take(log, who[from], &body, &truth),
                    None => nodes[to].gov_take(&body, &truth),
                };
                met[0] += usize::from(got.len() > 1);
                met[1] += usize::from(to == from);
                if mode != Off {
                    met[3] += usize::from(nodes[to].admission()[0] > 0);
                }
            } else {
                let i = rng.below(4);
                let from = (i + 1 + rng.below(3)) % 4;
                let log = rng.below(2);
                let body = answer_between(&mut nodes, from, i, log);
                met[0] += usize::from(nodes[i].take(log, who[from], &body, &truth).len() > 1);
                met[2] += 1;
            }
        }
        for (to, from, log, body) in flying {
            match log {
                Some(log) => nodes[to].take(log, who[from], &body, &truth),
                None => nodes[to].gov_take(&body, &truth),
            };
        }
        for log in 0..2 {
            for i in 0..4 {
                assert_eq!(shown(&nodes[i].logs[log]), shown(&nodes[0].logs[log]), "set-up: seed {seed}, all agree");
            }
        }
        for node in &nodes {
            node.replays();
        }
    }
    for (what, (got, least)) in ["several at once", "back to the author", "pulls", "held"].iter().zip(met.iter().zip(least)) {
        assert!(*got >= least, "set-up: {what}: {got}, at least {least}");
    }
}

fn answer_between(nodes: &mut [Node], donor: usize, asker: usize, log: usize) -> Opaque {
    let frontier = nodes[asker].logs[log].frontier();
    nodes[donor].logs[log].ops_since(frontier).expect("set-up: an answer")
}

#[test]
fn st27_off_schedules() {
    schedules(Off, 40, [50, 50, 50, 0]);
}

#[test]
fn st27_lite_schedules() {
    schedules(Lite, 15, [20, 20, 20, 5]);
}

#[test]
fn st27_signed_schedules() {
    schedules(Signed, 6, [8, 8, 8, 2]);
}
