//! XM.03 oracle, the shared part: a two-replica `ModelLog` player, the operation form
//! the generated-side drivers write (`fixtures/xm03/gen/common.rs`), the replay of a
//! trace, and the checks on every read. Spec: `cea-cdrt-knowledge/spec/items/XM.03.md`.
//!
//! A trace is one JSON event per line: `{"seat":s,"op":<op>}` (replica s sends the
//! operation), `{"deliver":s}` (replica s receives everything the other sent
//! since, in send order), `{"read":"<point>"}` (both replicas are read and compared
//! with `<seed>.<point>.<a|b>.xmi`). An operation is a JSON array:
//! `["on",class,feature,X]` `["is",class,X]` `["set",X]` `["ins",pos,X]` `["at",pos,X]`
//! `["del",pos]` `["key",scalar,X]` `["new"]` `["chr",pos,c]` `["delchr",pos]`
//! `["insert",pos,scalar]` `["link"|"unlink",path]` (path into the replica's
//! identified read, ending at an object whose `__id` is linked) and
//! `[<inc|dec|write|add|remove>,scalar]`, `[<reset|enable|disable>]`; a scalar is
//! `["int",n]` `["float",x]` `["text",s]` `["char",c]` `["enum",name,literal]`.
#![allow(dead_code)]

use std::collections::HashSet;
use std::path::PathBuf;

use moirai_crdt::utils::bootstrap::twins_log;
use moirai_interp::eval::read_identified;
use moirai_interp::leaf::{LeafOp, Scalar};
use moirai_interp::testing::{class_slot, feature_slot, install};
use moirai_interp::xmi::{XmiProfile, read_xmi};
use moirai_interp::{InstanceOp, ModelLog, ModelOp};
use moirai_protocol::broadcast::{message::EventMessage, tcsb::Tcsb};
use moirai_protocol::replica::{IsReplica, Replica};
use moirai_semantics::{MetamodelSemantics, from_descriptor};
use serde_json::Value;

use crate::xm02::renumber;

pub type Rep = Replica<ModelLog, Tcsb<ModelOp>>;

/// The fixtures, or the folder `XM03_DIR` names (the gate's fresh run).
pub fn dir() -> PathBuf {
    std::env::var_os("XM03_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/xm03"))
}

pub fn read(model: &str, file: &str) -> String {
    let path = dir().join(model).join(file);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("XM03 fixture {}: {why}", path.display()))
}

pub fn profile(model: &str) -> XmiProfile {
    serde_json::from_str(&read(model, "xmi-profile.json")).unwrap_or_else(|why| {
        panic!("XM03 {model}: XmiProfile does not read describe's profile: {why}")
    })
}

/// Two replicas of one model, opened on `a` with the descriptor and delivered to `b`.
pub struct Play {
    pub sem: MetamodelSemantics,
    pub reps: [Rep; 2],
    pending: [Vec<EventMessage<ModelOp>>; 2],
}

impl Play {
    pub fn new(model: &str) -> Self {
        let descriptor: Value =
            serde_json::from_str(&read(model, "metamodel.json")).expect("a JSON descriptor");
        let sem = from_descriptor(&descriptor).expect("moirai-semantics reads the descriptor");
        let (mut a, mut b) = twins_log::<ModelLog>();
        let opened = a
            .send(install("xm03", &descriptor))
            .expect("a fresh log takes its Install");
        b.receive(opened);
        Play {
            sem,
            reps: [a, b],
            pending: [Vec::new(), Vec::new()],
        }
    }
    pub fn send(&mut self, seat: usize, op: ModelOp) -> Result<(), String> {
        let msg = self.reps[seat]
            .send(op.clone())
            .map_err(|why| format!("replica {seat} refused {op:?}: {why}"))?;
        self.pending[seat].push(msg);
        Ok(())
    }
    pub fn deliver(&mut self, to: usize) {
        for msg in std::mem::take(&mut self.pending[1 - to]) {
            self.reps[to].receive(msg);
        }
    }
    pub fn state(&self, seat: usize) -> &ModelLog {
        self.reps[seat].state()
    }
    pub fn identified(&self, seat: usize) -> Value {
        let log = self.state(seat);
        read_identified(log.semantics().expect("installed"), log.root())
    }

    /// The operation form, built by name from the descriptor; links resolve in seat's read.
    pub fn op(&self, seat: usize, v: &Value) -> Result<InstanceOp, String> {
        let a = v
            .as_array()
            .ok_or_else(|| format!("not an operation: {v}"))?;
        let word = a
            .first()
            .and_then(Value::as_str)
            .ok_or_else(|| format!("not an operation: {v}"))?;
        let s = |i: usize| {
            a.get(i)
                .and_then(Value::as_str)
                .ok_or_else(|| format!("argument {i} of {v}"))
        };
        let n = |i: usize| {
            a.get(i)
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .ok_or_else(|| format!("argument {i} of {v}"))
        };
        let x = |i: usize| a.get(i).ok_or_else(|| format!("argument {i} of {v}"));
        let leaf = |op: LeafOp| Ok(InstanceOp::Leaf(op));
        match word {
            "on" => {
                let class = class_slot(&self.sem, s(1)?);
                let field =
                    InstanceOp::field(feature_slot(&self.sem, class, s(2)?), self.op(seat, x(3)?)?);
                Ok(InstanceOp::variant(class, field))
            }
            "is" => Ok(InstanceOp::variant(
                class_slot(&self.sem, s(1)?),
                self.op(seat, x(2)?)?,
            )),
            "set" => Ok(InstanceOp::set(self.op(seat, x(1)?)?)),
            "ins" => Ok(InstanceOp::insert(n(1)?, self.op(seat, x(2)?)?)),
            "at" => Ok(InstanceOp::at(n(1)?, self.op(seat, x(2)?)?)),
            "del" => Ok(InstanceOp::delete(n(1)?)),
            "key" => Ok(InstanceOp::entry(
                self.scalar(x(1)?)?,
                self.op(seat, x(2)?)?,
            )),
            "new" => Ok(InstanceOp::New),
            "chr" => leaf(LeafOp::InsertChar {
                pos: n(1)?,
                ch: s(2)?.chars().next().ok_or("an empty character")?,
            }),
            "delchr" => leaf(LeafOp::DeleteChar { pos: n(1)? }),
            "insert" => leaf(LeafOp::Insert {
                pos: n(1)?,
                value: self.scalar(x(2)?)?,
            }),
            "inc" => leaf(LeafOp::Inc(self.scalar(x(1)?)?)),
            "dec" => leaf(LeafOp::Dec(self.scalar(x(1)?)?)),
            "write" => leaf(LeafOp::Write(self.scalar(x(1)?)?)),
            "add" => leaf(LeafOp::Add(self.scalar(x(1)?)?)),
            "remove" => leaf(LeafOp::Remove(self.scalar(x(1)?)?)),
            "reset" => leaf(LeafOp::Reset),
            "enable" => leaf(LeafOp::Enable),
            "disable" => leaf(LeafOp::Disable),
            "link" | "unlink" => {
                let mut at = self.identified(seat);
                for step in x(1)?.as_array().ok_or("a link path")? {
                    at = match step {
                        Value::String(k) => at.get(k).cloned(),
                        Value::Number(i) => {
                            at.get(i.as_u64().unwrap_or(u64::MAX) as usize).cloned()
                        }
                        _ => None,
                    }
                    .ok_or_else(|| {
                        format!("the link path {} leaves the read at {step}", x(1).unwrap())
                    })?;
                }
                let id = at
                    .get("__id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("no __id at the link path {}", x(1).unwrap()))?
                    .to_string();
                leaf(if word == "link" {
                    LeafOp::Link(id)
                } else {
                    LeafOp::Unlink(id)
                })
            }
            other => Err(format!("an unknown operation {other}")),
        }
    }

    pub fn scalar(&self, v: &Value) -> Result<Scalar, String> {
        let a = v.as_array().ok_or_else(|| format!("not a scalar: {v}"))?;
        let s = |i: usize| {
            a.get(i)
                .and_then(Value::as_str)
                .ok_or_else(|| format!("argument {i} of {v}"))
        };
        match a.first().and_then(Value::as_str) {
            Some("int") => Ok(Scalar::Int(
                a.get(1).and_then(Value::as_i64).ok_or("an integer")?,
            )),
            Some("float") => Ok(Scalar::float(
                a.get(1).and_then(Value::as_f64).ok_or("a float")?,
            )),
            Some("text") => Ok(Scalar::text(s(1)?)),
            Some("char") => Ok(Scalar::Char(
                s(1)?.chars().next().ok_or("an empty character")?,
            )),
            Some("enum") => {
                let entry = self
                    .sem
                    .enums
                    .iter()
                    .find(|e| &*e.name == s(1).unwrap())
                    .ok_or_else(|| format!("no enum in {v}"))?;
                let at = entry
                    .literals
                    .iter()
                    .position(|l| &**l == s(2).unwrap())
                    .ok_or_else(|| format!("no literal in {v}"))?;
                Ok(Scalar::Enum(entry.slot.0, at as u16))
            }
            _ => Err(format!("an unknown scalar {v}")),
        }
    }
}

/// F1 on one read, before renumbering: every xmi:id is arachne_ and lowercase hex
/// pairs (an XML NCName), no id twice, and every reference (an attribute whose value
/// is a list of #tokens) names an id of the document.
pub fn ids(xmi: &str) -> Result<(), String> {
    let mut seen = HashSet::new();
    let mut refs = Vec::new();
    for (name, value) in attributes(xmi) {
        if name == "xmi:id" {
            let hex = value
                .strip_prefix("arachne_")
                .ok_or_else(|| format!("xmi:id {value} lacks the arachne_ prefix"))?;
            if hex.is_empty()
                || hex.len() % 2 != 0
                || !hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(format!(
                    "xmi:id {value} is not arachne_ and lowercase hex pairs"
                ));
            }
            if !seen.insert(value.to_string()) {
                return Err(format!("xmi:id {value} appears twice"));
            }
        } else if !value.is_empty() && value.split(' ').all(|t| t.starts_with('#')) {
            refs.extend(
                value
                    .split(' ')
                    .map(|t| (name.to_string(), t[1..].to_string())),
            );
        }
    }
    match refs.into_iter().find(|(_, id)| !seen.contains(id)) {
        Some((name, id)) => Err(format!(
            "{name} names #{id}, which no element of the document has"
        )),
        None => Ok(()),
    }
}

fn attributes(xmi: &str) -> Vec<(&str, &str)> {
    let mut out = Vec::new();
    let mut rest = xmi;
    while let Some(eq) = rest.find("=\"") {
        let name = rest[..eq]
            .rsplit(|c: char| c.is_ascii_whitespace() || c == '<')
            .next()
            .unwrap_or("");
        let end = eq + 2 + rest[eq + 2..].find('"').expect("a closed attribute value");
        out.push((name, &rest[eq + 2..end]));
        rest = &rest[end + 1..];
    }
    out
}

/// Replays one trace; every read is checked (F1) and compared, renumbered, with its
/// golden; at the end the two interpreter replicas must read the same. Returns the
/// failures, empty when the sequence holds.
pub fn replay(model: &str, seed: &str, profile: &XmiProfile) -> Vec<String> {
    let mut play = Play::new(model);
    let mut failures = Vec::new();
    for (n, line) in read(model, &format!("{seed}.trace")).lines().enumerate() {
        let event: Value = serde_json::from_str(line)
            .unwrap_or_else(|why| panic!("XM03 {model}/{seed} line {}: {why}", n + 1));
        if let Some(seat) = event.get("seat").and_then(Value::as_u64) {
            let seat = seat as usize;
            let sent = play
                .op(seat, &event["op"])
                .and_then(|op| play.send(seat, op.into_model_op()));
            if let Err(why) = sent {
                failures.push(format!("{model}/{seed} line {}: {why}", n + 1));
                return failures;
            }
        } else if let Some(to) = event.get("deliver").and_then(Value::as_u64) {
            play.deliver(to as usize);
        } else if let Some(point) = event.get("read").and_then(Value::as_str) {
            for (seat, name) in ["a", "b"].iter().enumerate() {
                let at = format!("{model}/{seed} {point} replica {name}");
                let golden = renumber(&read(model, &format!("{seed}.{point}.{name}.xmi")))
                    .unwrap_or_else(|why| {
                        panic!("XM03 instrument: the golden {at} does not renumber: {why}")
                    });
                match read_xmi(play.state(seat), profile) {
                    Err(why) => failures.push(format!("{at}: read_xmi refused: {why:?}")),
                    Ok(xmi) => {
                        let xmi: String = xmi;
                        if let Err(why) = ids(&xmi) {
                            failures.push(format!("{at}: F1: {why}"));
                        }
                        match renumber(&xmi) {
                            Ok(got) if got == golden => {}
                            Ok(got) => failures.push(format!(
                                "{at}: read_xmi differs from the generated path\n--- golden (renumbered)\n{golden}--- read_xmi (renumbered)\n{got}"
                            )),
                            Err(why) => failures.push(format!("{at}: F1: {why}")),
                        }
                    }
                }
            }
            if point == "end" && play.identified(0) != play.identified(1) {
                failures.push(format!(
                    "{model}/{seed} end: the two interpreter replicas read differently"
                ));
            }
        } else {
            panic!(
                "XM03 {model}/{seed} line {}: an unknown event {line}",
                n + 1
            );
        }
    }
    failures
}

/// The seed list's lines for one model, from `seeds.txt` beside the traces.
pub fn seeds(model: &str) -> Vec<(String, String)> {
    let list = std::fs::read_to_string(dir().join("seeds.txt")).expect("the seed list");
    list.lines()
        .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            (f[0] == model).then(|| (f[1].to_string(), f[2].to_string()))
        })
        .collect()
}
