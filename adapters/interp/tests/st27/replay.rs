//! ST.27 oracle, the parts two test files share (vault spec/items/ST.27.md): reading the rows of one
//! node and replaying them, in their order, into a fresh replica of another name.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use moirai_governance::seam::hash::Hash;
use moirai_governance::{GenesisCertificate, SignedGovOp};
use moirai_interp::ModelOp;
use moirai_netstack::{Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{GovernedFactory, OpRow, Row, governed, log_id};
use moirai_netstack_interp::{Factory, factory};
use moirai_protocol::clock::version_vector::Version;
use moirai_protocol::event::Event;
use serde_json::{Value, json as j};

pub type Port = <GovernedFactory<Factory> as ReplicaFactory>::Replica;
pub type Counts = BTreeMap<String, u64>;

/// The ops of each author in a version, zero left out.
pub fn counts(version: &Version) -> Counts {
    version
        .iter()
        .filter(|(_, seq)| *seq > 0)
        .map(|(idx, seq)| {
            let id = version.resolver().resolve(idx).expect("a named entry");
            (id.0.clone(), seq as u64)
        })
        .collect()
}

pub fn delivered(port: &Port) -> Counts {
    let model = port.model().expect("a model log");
    counts(model.model().tcsb().matrix_clock().origin_version())
}

/// The event of a one-op frame, and its cut (null with governance off).
pub fn event_of(frame: &Value) -> (Event<ModelOp>, Value) {
    let payload = &frame["payload"];
    let (event, cut) = match payload.get("Event") {
        Some(event) => (event, Value::Null),
        None => (&payload["Governed"][0], payload["Governed"][1].clone()),
    };
    let event = serde_json::from_value(event.clone())
        .unwrap_or_else(|e| panic!("a frame of one op, not {frame}: {e}"));
    (event, cut)
}

/// What makes a frame that op and no other: the number of no member table is in it.
pub fn canon(frame: &Value) -> Value {
    let (event, cut) = event_of(frame);
    j!({
        "log": frame["log_id"],
        "author": event.id().origin_id().0,
        "seq": event.id().seq(),
        "lamport": event.lamport(),
        "op": event.op(),
        "version": counts(event.version()),
        "cut": cut,
    })
}

pub fn frame(row: &OpRow) -> Opaque {
    serde_json::from_slice(&row.frame).expect("a row's frame is JSON")
}

pub fn hashes(value: &Value) -> Vec<String> {
    let list: Vec<Hash> = serde_json::from_value(value.clone()).expect("a list of hashes");
    list.iter().map(ToString::to_string).collect()
}

pub fn gov_op(body: &[u8]) -> SignedGovOp {
    serde_json::from_slice(body).expect("a governance row's op")
}

/// The first thing wrong with the order or the naming of the rows, read on their own. "base" is
/// what a log held before its first row (an adopted state).
pub fn order(rows: &[Row], base: &BTreeMap<String, Counts>) -> Result<(), String> {
    let mut have = base.clone();
    let mut members = BTreeSet::new();
    let mut placed = BTreeSet::new();
    let mut names = BTreeSet::new();
    for (n, row) in rows.iter().enumerate() {
        let wrong = |why: String| Err(format!("row {}: {why}", n + 1));
        match row {
            Row::Member { id } => {
                if !members.insert(id.clone()) {
                    return wrong(format!("member {id} again"));
                }
            }
            Row::Gov { hash, op } => {
                let op = gov_op(op);
                if op.hash().to_string() != *hash || !placed.insert(hash.clone()) {
                    return wrong(format!("governance op {hash} is another, or there already"));
                }
                if let Some(p) = op.predecessors().iter().find(|p| !placed.contains(&p.to_string())) {
                    return wrong(format!("governance op {hash} before its predecessor {p}"));
                }
            }
            Row::Op(op) => {
                let frame = frame(op);
                let (event, cut) = event_of(&frame);
                let (author, seq) = (&event.id().origin_id().0, event.id().seq() as u64);
                if (author, seq, frame["log_id"].as_str()) != (&op.author, op.seq, Some(op.log.as_str())) {
                    return wrong(format!("its frame is {author}'s op {seq}, its key {} {}", op.author, op.seq));
                }
                let have = have.entry(op.log.clone()).or_default();
                for (id, seq) in counts(event.version()) {
                    let held = have.get(&id).copied().unwrap_or(0);
                    let fits = if id == op.author { held + 1 == seq } else { held >= seq };
                    if !fits {
                        return wrong(format!("{author}'s op {seq} follows {id}'s op {seq}, and {held} of {id} came before"));
                    }
                    if !members.contains(&id) {
                        return wrong(format!("{author}'s op comes before the member row of {id}"));
                    }
                }
                have.insert(op.author.clone(), op.seq);
                if cut.is_null() {
                    if !op.heads.is_empty() || op.name.is_some() || op.survived {
                        return wrong("governance off, it has heads, a name or a survival".into());
                    }
                    continue;
                }
                let gref: Vec<String> = match &cut["gref"]["heads"] {
                    Value::Null => hashes(&cut["gref"]),
                    heads => hashes(heads),
                };
                if let Some(h) = gref.iter().chain(&op.heads).find(|h| !placed.contains(*h)) {
                    return wrong(format!("it names governance op {h}, which no earlier row holds"));
                }
                if base.is_empty()
                    && let Some(p) = hashes(&cut["predecessors"]).into_iter().find(|p| !names.contains(p))
                {
                    return wrong(format!("it follows op {p}, and no earlier row has that name"));
                }
                match &op.name {
                    Some(name) => names.insert(name.clone()),
                    None => return wrong("governance on, it has no name".into()),
                };
            }
            Row::State { .. } => return wrong("a saved state: nobody asked for one".into()),
        }
    }
    Ok(())
}

/// What a replica shows of one log.
#[derive(Debug, PartialEq)]
pub struct Shown {
    pub state: Value,
    pub identified: Value,
    pub delivered: Counts,
}

pub fn shown(port: &Port) -> Shown {
    Shown {
        state: port.read_state(),
        identified: port.read_identified(),
        delivered: delivered(port),
    }
}

/// The fold of G: session, heads, members, invitations.
pub fn fold(gov: &Port) -> Value {
    let view = gov.read_state();
    j!([view["session"], view["heads"], view["members"], view["invited"]])
}

/// Replays the rows, one by one, into a fresh replica named "reader": every row is taken, and every
/// op row adds exactly one op. Only a survivor may wait, as it did here, for a later row to lift its
/// fence. Answers each log's state, and G's fold.
pub fn replay(
    genesis: Option<GenesisCertificate>,
    rows: &[Row],
) -> Result<(BTreeMap<String, Shown>, Option<Value>), String> {
    let glog = genesis.as_ref().map(|g| log_id(&g.session_id()));
    let mut f = governed(factory(), genesis);
    let me = "reader";
    let members = [me.to_string()];
    let mut logs: BTreeMap<String, Port> = rows
        .iter()
        .filter_map(|row| match row {
            Row::Op(op) => Some(op.log.clone()),
            _ => None,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|log| (log.clone(), f.open(&log, me, &members)))
        .collect();
    let mut gov = glog.map(|glog| f.open(glog.as_str(), me, &members));
    let mut given: BTreeMap<String, [u64; 2]> = BTreeMap::new();
    for (n, row) in rows.iter().enumerate() {
        match row {
            Row::Op(op) => {
                let port = logs.get_mut(&op.log).expect("opened");
                let [all, survivors] = given.entry(op.log.clone()).or_default();
                *all += 1;
                *survivors += u64::from(op.survived);
                port.apply_remote(&op.author, frame(op))
                    .map_err(|e| format!("row {}: {}'s op {} refused: {e}", n + 1, op.author, op.seq))?;
                let now = port.progress().delivered as u64;
                if now > *all || now + *survivors < *all {
                    return Err(format!(
                        "row {}: after {}'s op {} of log {} the replica has {now} ops, the rows {all}, {survivors} survivors",
                        n + 1, op.author, op.seq, op.log
                    ));
                }
            }
            Row::Gov { op, .. } => {
                let op: Value = serde_json::from_slice(op).expect("JSON");
                gov.as_mut()
                    .ok_or("a governance row, and no genesis was given")?
                    .apply_remote("reader-from", j!({ "ops": [op] }))
                    .map_err(|e| format!("row {}: {e}", n + 1))?;
            }
            _ => {}
        }
    }
    for (log, [all, _]) in &given {
        let now = logs[log].progress().delivered as u64;
        if now != *all {
            return Err(format!("log {log}: {all} rows, and the replica has {now} ops"));
        }
    }
    let shown = logs.iter().map(|(log, port)| (log.clone(), shown(port))).collect();
    Ok((shown, gov.as_ref().map(fold)))
}
