//! EC.11 oracle, the part both of its test files share: the kanban fixture,
//! the operations its scenarios are written with, the scenarios, and what a
//! replica stores, sends and serves at each of their checkpoints.
//!
//! The spec is `cea-cdrt-knowledge/spec/items/EC.11.md`. The fixture is
//! `tests/fixtures/ec11/kanban.ecore`; `kanban.describe` beside it is what
//! `arachne describe` printed for it at Arachne
//! `akira/interpreter-modelstore` 359af97, byte for byte. It has no `.json`
//! extension so that EC.R1a's walk of the descriptor fixtures does not count it.
//!
//! ```text
//! Board   root; title 1..1 text, tags 0..2 text (an ordered set),
//!         lanes 1..* Lane (eKeys name), owner 1..1 Member, items 0..* Item
//! Lane    name 1..1 text
//! Member  handle 0..1 text
//! Item    code 0..1 text, iD
//! ```
//!
//! Every scenario is [`play`]: replica `a` opens the model, writes a base and
//! `b` delivers it (checkpoint `base`); then `a` and `b` each write their own
//! operations without seeing the other's (`apart`); then each delivers what
//! the other wrote (`merged`), so `a` applies its own operations first and
//! `b` the other way round.
#![allow(dead_code)]

use moirai_crdt::utils::bootstrap::twins_log;
use moirai_interp::eval::read_identified;
use moirai_interp::leaf::{LeafOp, Scalar};
use moirai_interp::testing::{class_slot, feature_slot, install};
use moirai_interp::{InstanceOp, ModelLog, ModelOp};
use moirai_protocol::broadcast::{message::EventMessage, tcsb::Tcsb};
use moirai_protocol::data_type::query::Read;
use moirai_protocol::replica::{IsReplica, Replica};
use moirai_semantics::{MetamodelSemantics, from_descriptor};
use serde_json::Value;

/// `arachne describe tests/fixtures/ec11/kanban.ecore`, Arachne 359af97.
pub const KANBAN: &str = include_str!("../fixtures/ec11/kanban.describe");

pub type Rep = Replica<ModelLog, Tcsb<ModelOp>>;
pub type Msg = EventMessage<ModelOp>;

pub fn descriptor() -> Value {
    serde_json::from_str(KANBAN).expect("the fixture is JSON")
}

/// Operations on one board, built from the kanban table by name.
pub struct Kanban(MetamodelSemantics);

impl Kanban {
    pub fn new() -> Self {
        Kanban(from_descriptor(&descriptor()).expect("moirai-semantics reads the fixture"))
    }

    fn is(&self, class: &str, inner: InstanceOp) -> InstanceOp {
        InstanceOp::variant(class_slot(&self.0, class), inner)
    }

    fn at(&self, class: &str, feature: &str, inner: InstanceOp) -> InstanceOp {
        InstanceOp::field(
            feature_slot(&self.0, class_slot(&self.0, class), feature),
            inner,
        )
    }

    fn board(&self, feature: &str, inner: InstanceOp) -> ModelOp {
        self.is("Board", self.at("Board", feature, inner))
            .into_model_op()
    }

    /// `Board.title`, one character per operation.
    pub fn title(&self, text: &str) -> Vec<ModelOp> {
        text.chars()
            .enumerate()
            .map(|(at, ch)| self.board("title", chr(at, ch)))
            .collect()
    }

    /// One value into `Board.tags` at `pos`.
    pub fn tag(&self, pos: usize, value: &str) -> ModelOp {
        self.board(
            "tags",
            InstanceOp::Leaf(LeafOp::Insert {
                pos,
                value: Scalar::text(value),
            }),
        )
    }

    /// A lane named `name` inserted into `Board.lanes` at `pos`.
    pub fn lane(&self, pos: usize, name: &str) -> Vec<ModelOp> {
        self.inserted("lanes", pos, name, |k, at, ch| {
            k.is("Lane", k.at("Lane", "name", chr(at, ch)))
        })
    }

    /// An item whose `code` is `code`, inserted into `Board.items` at `pos`.
    pub fn item(&self, pos: usize, code: &str) -> Vec<ModelOp> {
        self.inserted("items", pos, code, |k, at, ch| {
            k.is("Item", k.at("Item", "code", InstanceOp::set(chr(at, ch))))
        })
    }

    /// The insert carries the first character and every later one is an
    /// update of what it made.
    fn inserted(
        &self,
        feature: &str,
        pos: usize,
        text: &str,
        write: impl Fn(&Self, usize, char) -> InstanceOp,
    ) -> Vec<ModelOp> {
        text.chars()
            .enumerate()
            .map(|(at, ch)| {
                let op = write(self, at, ch);
                self.board(
                    feature,
                    if at == 0 {
                        InstanceOp::insert(pos, op)
                    } else {
                        InstanceOp::at(pos, op)
                    },
                )
            })
            .collect()
    }

    /// Take the lane at `pos` out of `Board.lanes`.
    pub fn drop_lane(&self, pos: usize) -> ModelOp {
        self.board("lanes", InstanceOp::delete(pos))
    }

    /// `Board.owner`, a member whose `handle` is `handle`.
    pub fn owner(&self, handle: &str) -> Vec<ModelOp> {
        handle
            .chars()
            .enumerate()
            .map(|(at, ch)| {
                self.board(
                    "owner",
                    self.is(
                        "Member",
                        self.at("Member", "handle", InstanceOp::set(chr(at, ch))),
                    ),
                )
            })
            .collect()
    }

    /// The base every scenario starts from: title `Q`, tags `x` and `y`
    /// (two of two), lanes `todo` and `done`, the owner `m` when `owner`,
    /// and items coded `K1` and `K2`.
    pub fn base(&self, owner: bool) -> Vec<ModelOp> {
        let mut ops = self.title("Q");
        ops.push(self.tag(0, "x"));
        ops.push(self.tag(1, "y"));
        ops.extend(self.lane(0, "todo"));
        ops.extend(self.lane(1, "done"));
        if owner {
            ops.extend(self.owner("m"));
        }
        ops.extend(self.item(0, "K1"));
        ops.extend(self.item(1, "K2"));
        ops
    }
}

fn chr(pos: usize, ch: char) -> InstanceOp {
    InstanceOp::Leaf(LeafOp::InsertChar { pos, ch })
}

/// What a test watches while a scenario plays. Every hook does nothing unless
/// a test says otherwise.
pub trait Watch {
    /// After every operation `rep` sent or delivered.
    fn step(&mut self, _rep: &Rep) {}
    /// Every event a replica sent, in the order it was sent.
    fn sent(&mut self, _msg: &Msg) {}
    /// At `opened`, `base`, `apart` and `merged`, on both replicas.
    fn checkpoint(&mut self, _label: &str, _a: &Rep, _b: &Rep) {}
}

fn send(rep: &mut Rep, ops: Vec<ModelOp>, w: &mut impl Watch) -> Vec<Msg> {
    let mut sent = Vec::new();
    for op in ops {
        let msg = rep
            .send(op.clone())
            .unwrap_or_else(|why| panic!("EC11 fixture: {} refused {op:?}: {why}", rep.id()));
        w.sent(&msg);
        w.step(rep);
        sent.push(msg);
    }
    sent
}

fn deliver(rep: &mut Rep, msgs: &[Msg], w: &mut impl Watch) {
    for msg in msgs {
        rep.receive(msg.clone());
        w.step(rep);
    }
}

/// One scenario, as the module documentation describes it. Returns both
/// replicas once each has delivered everything.
pub fn play(
    w: &mut impl Watch,
    owner: bool,
    a_ops: Vec<ModelOp>,
    b_ops: Vec<ModelOp>,
) -> (Rep, Rep) {
    let k = Kanban::new();
    let (mut a, mut b) = twins_log::<ModelLog>();
    let opened = send(&mut a, vec![install("ec11", &descriptor())], w);
    deliver(&mut b, &opened, w);
    w.checkpoint("opened", &a, &b);
    let base = send(&mut a, k.base(owner), w);
    deliver(&mut b, &base, w);
    w.checkpoint("base", &a, &b);
    let from_a = send(&mut a, a_ops, w);
    let from_b = send(&mut b, b_ops, w);
    w.checkpoint("apart", &a, &b);
    deliver(&mut a, &from_b, w);
    deliver(&mut b, &from_a, w);
    w.checkpoint("merged", &a, &b);
    (a, b)
}

/// The three scenarios, by name.
pub const SCENARIOS: [&str; 3] = ["w12", "round", "emptied"];

/// Play one of [`SCENARIOS`].
///
/// - `w12`, note 44's W12 claim: `a` adds `c` and `b` adds `d` to `tags`,
///   each a third value of a 0..2 feature.
/// - `round`: each adds a third tag, a lane named `wip` and an item coded
///   `Z9`, so the merged board holds four tags, two `wip` lanes (one eKeys
///   tuple twice) and two `Z9` items (one iD value twice).
/// - `emptied`: no owner (a required single containment with no value), and
///   `a` removes the first lane while `b` removes the second, which empties
///   the 1..* `lanes` once both are delivered.
pub fn scenario(name: &str, w: &mut impl Watch) -> (Rep, Rep) {
    let k = Kanban::new();
    match name {
        "w12" => play(w, true, vec![k.tag(2, "c")], vec![k.tag(2, "d")]),
        "round" => {
            let side = |tag: &str| {
                let mut ops = vec![k.tag(2, tag)];
                ops.extend(k.lane(2, "wip"));
                ops.extend(k.item(2, "Z9"));
                ops
            };
            play(w, true, side("c"), side("d"))
        }
        "emptied" => play(w, false, vec![k.drop_lane(0)], vec![k.drop_lane(1)]),
        other => panic!("no scenario {other}"),
    }
}

/// The identified read, `null` before the table has landed.
pub fn identified(rep: &Rep) -> Value {
    let log = rep.state();
    match log.semantics() {
        Some(sem) => read_identified(sem, log.root()),
        None => Value::Null,
    }
}

/// Everything a replica stores, sends and serves, at every checkpoint: the
/// serialized log (the model state, its table and its descriptor), the state
/// snapshot a joiner would be sent, the default read, the identified read,
/// the migration status and the unresolved count; and every event sent.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub state: Vec<String>,
    pub snapshot: Vec<String>,
    pub read: Vec<String>,
    pub identified: Vec<String>,
    pub status: Vec<String>,
    pub log: Vec<String>,
}

impl Snapshot {
    /// The parts by name, in a fixed order.
    pub fn parts(&self) -> [(&'static str, &Vec<String>); 6] {
        [
            ("state", &self.state),
            ("snapshot", &self.snapshot),
            ("read", &self.read),
            ("identified", &self.identified),
            ("status", &self.status),
            ("log", &self.log),
        ]
    }
}

impl Watch for Snapshot {
    fn sent(&mut self, msg: &Msg) {
        self.log
            .push(serde_json::to_string(msg.event()).expect("an event serializes"));
    }

    fn checkpoint(&mut self, label: &str, a: &Rep, b: &Rep) {
        for (name, rep) in [("a", a), ("b", b)] {
            let log = rep.state();
            let at = format!("{label} {name}");
            self.state.push(format!(
                "{at} {}",
                serde_json::to_string(log).expect("a model log serializes")
            ));
            self.snapshot.push(format!(
                "{at} {}",
                serde_json::to_string(&rep.snapshot()).expect("a snapshot serializes")
            ));
            self.read
                .push(format!("{at} {}", rep.query(&Read::<Value>::new())));
            self.identified.push(format!("{at} {}", identified(rep)));
            self.status
                .push(format!("{at} {} {}", log.migration(), log.unresolved()));
        }
    }
}

/// The served facts each scenario's expected report is computed from, read
/// off the identified read of a merged replica: the tag values, the lane
/// names, whether an owner is served, and the item codes.
pub fn facts(doc: &Value) -> (Vec<String>, Vec<String>, bool, Vec<String>) {
    let strings = |feature: &str, key: Option<&str>| -> Vec<String> {
        doc[feature]
            .as_array()
            .unwrap_or_else(|| panic!("EC11 fixture: no {feature} array in {doc}"))
            .iter()
            .map(|v| match key {
                Some(key) => v[key].as_str().unwrap_or("<absent>").to_string(),
                None => v.as_str().unwrap_or("<not a string>").to_string(),
            })
            .collect()
    };
    (
        strings("tags", None),
        strings("lanes", Some("name")),
        doc.get("owner").is_some(),
        strings("items", Some("code")),
    )
}
