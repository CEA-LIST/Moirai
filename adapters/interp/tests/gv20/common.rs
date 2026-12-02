//! GV.20 oracle, the parts its two files share (vault spec/items/GV.20.md): one replica of a
//! model log with governance off, lite or signed, driven through the port as the node drives it.
#![allow(dead_code)]

#[path = "../nw31p/common.rs"]
mod nw31p;

use std::collections::BTreeMap;

#[allow(unused_imports)] // each test file takes its own part
pub use nw31p::{LOG, OTHER, json, open_op, put};

use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, Principal, ReplicaKeypair};
use moirai_netstack::{LogPayload, Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{GovernedFactory, governed, log_id, signed};
use moirai_netstack_interp::{Factory, InterpReplica, factory};
use serde_json::Value;

pub type Port = <GovernedFactory<Factory> as ReplicaFactory>::Replica;
pub type Frontier = BTreeMap<String, usize>;

pub fn frontier_of(r: &InterpReplica) -> Frontier {
    r.model()
        .tcsb()
        .stability()
        .stable_version
        .into_iter()
        .collect()
}

/// The frontier `entries` as a map.
pub fn at(entries: &[(&str, usize)]) -> Frontier {
    entries.iter().map(|(id, n)| (id.to_string(), *n)).collect()
}

/// The first column that `now` has lower than `was`.
pub fn moved_back(was: &Frontier, now: &Frontier) -> Option<String> {
    was.iter().find_map(|(id, n)| {
        let to = now.get(id).copied().unwrap_or(0);
        (to < *n).then(|| format!("column {id} moved back from {n} to {to}"))
    })
}

pub fn keys(r: &impl ReplicaPort) -> Vec<String> {
    let mut keys: Vec<String> = match r.read_state() {
        Value::Object(map) => map.keys().cloned().collect(),
        _ => Vec::new(),
    };
    keys.sort();
    keys
}

pub fn submit(r: &mut impl ReplicaPort, key: &str) -> Opaque {
    r.submit(json(&put(key, 'x')))
        .unwrap_or_else(|e| panic!("set-up: {} refused its write {key}: {e}", r.replica_id()))
}

pub fn install(r: &mut impl ReplicaPort) -> Opaque {
    r.submit(json(&open_op()))
        .unwrap_or_else(|e| panic!("set-up: {} refused the Install: {e}", r.replica_id()))
}

pub fn take(r: &mut impl ReplicaPort, from: &str, body: &Opaque) {
    r.apply_remote(from, body.clone())
        .unwrap_or_else(|e| panic!("{} refused a body from {from}: {e}", r.replica_id()));
}

/// `donor`'s answer to `asker`'s frontier.
pub fn answer(donor: &mut impl ReplicaPort, asker: &impl ReplicaPort) -> Opaque {
    donor
        .ops_since(asker.frontier())
        .expect("set-up: the donor answers the frontier")
}

pub fn transfer(joiner: &mut impl ReplicaPort, donor: &mut impl ReplicaPort) {
    let (me, from) = (
        joiner.replica_id().to_string(),
        donor.replica_id().to_string(),
    );
    let (snapshot, log): (Opaque, LogPayload) = donor
        .state_transfer(&me)
        .expect("set-up: the donor offers a transfer")
        .expect("set-up: the transfer is made");
    joiner
        .adopt_transfer(&from, snapshot, log)
        .expect("set-up: the transfer is adopted");
}

/// The batch of an answer body: governance off `payload.Batch`, on `payload.GovernedBatch[0]`.
fn events(body: &mut Value) -> (&mut Vec<Value>, Option<&mut Vec<Value>>) {
    let payload = body["payload"].as_object_mut().expect("a payload");
    let (kind, value) = payload.iter_mut().next().expect("a payload kind");
    match (kind.as_str(), value) {
        ("Batch", batch) => (batch["events"].as_array_mut().expect("events"), None),
        ("GovernedBatch", Value::Array(parts)) => {
            let [batch, cuts] = &mut parts[..] else {
                panic!("a governed batch is a batch and its cuts")
            };
            (
                batch["events"].as_array_mut().expect("events"),
                Some(cuts.as_array_mut().expect("cuts")),
            )
        }
        (kind, _) => panic!("set-up: {kind} is no batch"),
    }
}

/// How many events an answer carries.
pub fn len(body: &Opaque) -> usize {
    events(&mut body.clone()).0.len()
}

/// The answer with its events (and cuts) rotated left by `by`.
pub fn rotated(body: &Opaque, by: usize) -> Opaque {
    let mut body = body.clone();
    let (events, cuts) = events(&mut body);
    events.rotate_left(by);
    if let Some(cuts) = cuts {
        cuts.rotate_left(by);
    }
    body
}

/// The answer with only the events `keep` says yes to.
pub fn only(body: &Opaque, keep: impl Fn(&Value) -> bool) -> Opaque {
    let mut body = body.clone();
    let (events, cuts) = events(&mut body);
    assert!(cuts.is_none(), "set-up: governance-off bodies only");
    events.retain(keep);
    body
}

/// The event of a governance-off submit body.
pub fn event(body: &Opaque) -> Value {
    body["payload"]["Event"].clone()
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mode {
    Lite,
    Signed,
}

pub const MODES: [Mode; 2] = [Mode::Lite, Mode::Signed];

/// One governed replica: M opened first, as model_node opens its default log before G.
pub struct Peer {
    pub mode: Mode,
    pub id: String,
    pub model: Port,
    pub gov: Port,
}

fn key(who: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(&format!("gv20-{who}"))
}

fn principal(mode: Mode, who: &str) -> Principal {
    match mode {
        Mode::Lite => Principal::new(who).expect("a principal"),
        Mode::Signed => key(who).public(),
    }
}

/// What `who` answers to on the wire.
pub fn id(mode: Mode, who: &str) -> String {
    match mode {
        Mode::Lite => who.to_string(),
        Mode::Signed => key(who).public().display_id(),
    }
}

/// `who` in a session a founded.
pub fn peer(mode: Mode, who: &str) -> Peer {
    let me = id(mode, who);
    let (mut f, glog) = match mode {
        Mode::Lite => {
            let genesis = GenesisCertificate::create_unsigned(
                principal(mode, "a"),
                "gv20",
                Policy::default(),
            );
            let glog = log_id(&genesis.session_id());
            (governed(factory(), Some(genesis)), glog)
        }
        Mode::Signed => {
            let genesis = GenesisCertificate::create(&key("a"), "gv20", Policy::default());
            let glog = log_id(&genesis.session_id());
            (signed(factory(), genesis, key(who)), glog)
        }
    };
    let members = [me.clone()];
    let model = f.open(LOG, &me, &members);
    let gov = f.open(glog.as_str(), &me, &members);
    Peer {
        mode,
        id: me,
        model,
        gov,
    }
}

/// a admits `who`; the op for the others.
pub fn admit(a: &mut Peer, who: &str) -> Opaque {
    let op = GovOp::Approve {
        principal: principal(a.mode, who),
        role: Role::Member,
        credential: Credential::Human,
    };
    a.gov
        .submit(serde_json::to_value(op).expect("a governance op serializes"))
        .expect("set-up: a's admission is accepted")
}

/// A governance op reaches `to`'s G only.
pub fn g_take(to: &mut Peer, body: &Opaque) {
    let from = id(to.mode, "z");
    to.gov
        .apply_remote(&from, body.clone())
        .expect("set-up: G takes the op");
}

impl Peer {
    pub fn frontier(&self) -> Frontier {
        frontier_of(&self.model.model().expect("a model log"))
    }

    /// [held, fenced, refused] on G's read-out, and its decisions on M as (decision, cause).
    pub fn admission(&self) -> ([u64; 3], Vec<(String, String)>) {
        let view = self.gov.read_state();
        let n = |k: &str| {
            view["admission"][LOG][k]
                .as_u64()
                .unwrap_or_else(|| panic!("no admission count {k}"))
        };
        let text = |v: &Value| v.as_str().unwrap_or_default().to_string();
        let decisions = view["decisions"]
            .as_array()
            .expect("a decisions list")
            .iter()
            .filter(|d| d["log"] == LOG)
            .map(|d| (text(&d["decision"]), text(&d["cause"])))
            .collect();
        ([n("held"), n("fenced"), n("refused")], decisions)
    }
}
