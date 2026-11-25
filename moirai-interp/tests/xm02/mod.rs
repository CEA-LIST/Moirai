//! XM.02 oracle, the shared part: the fixtures, a two-replica `ModelLog`
//! player, the id renumbering, and every scenario in the interpreter's
//! operations. Spec: `cea-cdrt-knowledge/spec/items/XM.02.md`.
//!
//! Each scenario here is the one of the same name in
//! `fixtures/xm02/gen/<model>.rs`, the generated side, operation for operation
//! and delivery for delivery. The interpreter's log opens with an `Install`
//! on `a`, delivered to `b` before the scenario starts; the generated log
//! has none. No scenario relies on a tie-break by event number, so that shift
//! does not matter.
#![allow(dead_code)]

use std::collections::HashMap;
use std::path::PathBuf;

use moirai_crdt::utils::bootstrap::twins_log;
use moirai_interp::eval::read_identified;
use moirai_interp::leaf::{LeafOp, Scalar};
use moirai_interp::testing::{class_slot, feature_slot, install};
use moirai_interp::{InstanceOp, ModelLog, ModelOp};
use moirai_protocol::broadcast::{message::EventMessage, tcsb::Tcsb};
use moirai_protocol::replica::{IsReplica, Replica};
use moirai_semantics::{MetamodelSemantics, from_descriptor};
use serde_json::Value;

pub type Rep = Replica<ModelLog, Tcsb<ModelOp>>;

/// `moirai-interp/tests/fixtures/xm02/<model>/<file>`.
pub fn fixture(model: &str, file: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/xm02")
        .join(model)
        .join(file);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("XM02 fixture {}: {why}", path.display()))
}

/// Two replicas of one model, opened on `a` with the descriptor
/// `describe` wrote and delivered to `b`.
pub struct Play {
    pub sem: MetamodelSemantics,
    pub reps: [Rep; 2],
    pending: [Vec<EventMessage<ModelOp>>; 2],
}

impl Play {
    pub fn new(model: &str) -> Self {
        let descriptor: Value =
            serde_json::from_str(&fixture(model, "metamodel.json")).expect("a JSON descriptor");
        let sem = from_descriptor(&descriptor).expect("moirai-semantics reads the descriptor");
        let (mut a, mut b) = twins_log::<ModelLog>();
        let opened = a
            .send(install("xm02", &descriptor))
            .expect("a fresh log takes its Install");
        b.receive(opened);
        Play {
            sem,
            reps: [a, b],
            pending: [Vec::new(), Vec::new()],
        }
    }

    fn send(&mut self, seat: usize, op: ModelOp) {
        let msg = self.reps[seat]
            .send(op.clone())
            .unwrap_or_else(|why| panic!("XM02 scenario: replica {seat} refused {op:?}: {why}"));
        self.pending[seat].push(msg);
    }
    pub fn a(&mut self, op: ModelOp) {
        self.send(0, op)
    }
    pub fn b(&mut self, op: ModelOp) {
        self.send(1, op)
    }
    fn deliver(&mut self, to: usize) {
        for msg in std::mem::take(&mut self.pending[1 - to]) {
            self.reps[to].receive(msg);
        }
    }
    pub fn to_a(&mut self) {
        self.deliver(0)
    }
    pub fn to_b(&mut self) {
        self.deliver(1)
    }
    /// Deliver everything both ways, `b` first, as the generated driver does.
    pub fn sync(&mut self) {
        self.to_b();
        self.to_a();
    }
    pub fn state(&self, seat: usize) -> &ModelLog {
        self.reps[seat].state()
    }
    /// The identified read of replica `seat` (reference targets are found in it).
    pub fn identified(&self, seat: usize) -> Value {
        let log = self.state(seat);
        read_identified(log.semantics().expect("installed"), log.root())
    }

    /// `Variant(class, inner)`.
    pub fn is(&self, class: &str, inner: InstanceOp) -> InstanceOp {
        InstanceOp::variant(class_slot(&self.sem, class), inner)
    }
    /// `Field(class.feature, inner)`, by visible slot.
    pub fn at(&self, class: &str, feature: &str, inner: InstanceOp) -> InstanceOp {
        InstanceOp::field(
            feature_slot(&self.sem, class_slot(&self.sem, class), feature),
            inner,
        )
    }
    /// `is(class, at(class, feature, inner))`.
    pub fn on(&self, class: &str, feature: &str, inner: InstanceOp) -> InstanceOp {
        self.is(class, self.at(class, feature, inner))
    }
    /// An operation on the root object, of class `class`.
    pub fn root(&self, class: &str, feature: &str, inner: InstanceOp) -> ModelOp {
        self.on(class, feature, inner).into_model_op()
    }
    /// The literal `literal` of enum `name`.
    pub fn literal(&self, name: &str, literal: &str) -> Scalar {
        let entry = self
            .sem
            .enums
            .iter()
            .find(|e| &*e.name == name)
            .unwrap_or_else(|| panic!("no enum {name}"));
        let at = entry
            .literals
            .iter()
            .position(|l| &**l == literal)
            .unwrap_or_else(|| panic!("no literal {literal}"));
        Scalar::Enum(entry.slot.0, at as u16)
    }
}

pub fn leaf(op: LeafOp) -> InstanceOp {
    InstanceOp::Leaf(op)
}
pub fn chr(pos: usize, ch: char) -> InstanceOp {
    leaf(LeafOp::InsertChar { pos, ch })
}
pub fn inc(by: Scalar) -> InstanceOp {
    leaf(LeafOp::Inc(by))
}
pub fn set(inner: InstanceOp) -> InstanceOp {
    InstanceOp::set(inner)
}
pub fn text(s: &str) -> Scalar {
    Scalar::text(s)
}

/// Decision (1) of the spec: every `xmi:id` value becomes `id<n>`, `n` its
/// rank in document order from 1; in every other attribute whose value is a
/// space-separated list of `#<id>` tokens naming ids of this document, each
/// token becomes `#id<n>` and the list is sorted by `n` (the generated path
/// orders such a list by its own ids, which the renumbering erases). Nothing
/// else changes. A duplicate `xmi:id` is an error.
pub fn renumber(xmi: &str) -> Result<String, String> {
    let attrs = attributes(xmi);
    let mut ids: HashMap<&str, usize> = HashMap::new();
    for &(name, value) in &attrs {
        if &xmi[name.0..name.1] == "xmi:id" {
            let id = &xmi[value.0..value.1];
            let n = ids.len() + 1;
            if ids.insert(id, n).is_some() {
                return Err(format!("xmi:id {id} appears twice"));
            }
        }
    }
    let mut out = String::with_capacity(xmi.len());
    let mut last = 0;
    for &(name, value) in &attrs {
        let raw = &xmi[value.0..value.1];
        let new = if &xmi[name.0..name.1] == "xmi:id" {
            Some(format!("id{}", ids[raw]))
        } else {
            let refs: Option<Vec<usize>> = raw
                .split(' ')
                .map(|token| token.strip_prefix('#').and_then(|id| ids.get(id).copied()))
                .collect();
            refs.filter(|refs| !refs.is_empty()).map(|mut refs| {
                refs.sort_unstable();
                refs.iter()
                    .map(|n| format!("#id{n}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            })
        };
        if let Some(new) = new {
            out.push_str(&xmi[last..value.0]);
            out.push_str(&new);
            last = value.1;
        }
    }
    out.push_str(&xmi[last..]);
    Ok(out)
}

type Span = (usize, usize);

/// Every `name="value"` of the document's tags, as byte spans. Values are
/// escaped (`"` is `&quot;`), so a value ends at the next `"`.
fn attributes(xmi: &str) -> Vec<(Span, Span)> {
    let bytes = xmi.as_bytes();
    let mut out = Vec::new();
    let mut at = 0;
    while let Some(found) = xmi[at..].find("=\"") {
        let eq = at + found;
        let mut start = eq;
        while start > 0 && !bytes[start - 1].is_ascii_whitespace() && bytes[start - 1] != b'<' {
            start -= 1;
        }
        let value_start = eq + 2;
        let value_end = value_start
            + xmi[value_start..]
                .find('"')
                .expect("a closed attribute value");
        out.push(((start, eq), (value_start, value_end)));
        at = value_end + 1;
    }
    out
}

// ---------------------------------------------------------------------------
// The scenarios, model by model, as in fixtures/xm02/gen/<model>.rs
// ---------------------------------------------------------------------------

pub type Scenario = (&'static str, fn(&mut Play));

/// `Variant(kind, Field(<its transparent field>, inner))`, json.ecore's one
/// wrapper.
fn kind(p: &Play, class: &str, inner: InstanceOp) -> InstanceOp {
    let field = if class == "Array" {
        "items"
    } else if class == "Object" {
        "entry"
    } else {
        "value"
    };
    p.on(class, field, inner)
}

fn put(p: &Play, key: &str, value: InstanceOp) -> InstanceOp {
    kind(p, "Object", InstanceOp::entry(text(key), value))
}

pub const JSON: [Scenario; 4] = [
    ("empty", |_| {}),
    ("edits", |p| {
        for (pos, ch) in "Ann & <Bo>".chars().enumerate() {
            p.a(put(p, "name", kind(p, "String", chr(pos, ch))).into_model_op());
        }
        p.a(put(p, "n", kind(p, "Number", inc(Scalar::float(2.5)))).into_model_op());
        p.a(put(p, "ok", kind(p, "Boolean", leaf(LeafOp::Enable))).into_model_op());
        p.a(put(
            p,
            "list",
            kind(
                p,
                "Array",
                InstanceOp::insert(0, kind(p, "Number", inc(Scalar::float(1.0)))),
            ),
        )
        .into_model_op());
        p.a(put(
            p,
            "list",
            kind(
                p,
                "Array",
                InstanceOp::insert(0, kind(p, "String", chr(0, 's'))),
            ),
        )
        .into_model_op());
        p.a(put(
            p,
            "o",
            put(p, "k", kind(p, "Boolean", leaf(LeafOp::Enable))),
        )
        .into_model_op());
    }),
    ("root_conflict", |p| {
        p.a(kind(p, "String", chr(0, 'x')).into_model_op());
        p.b(kind(p, "Number", inc(Scalar::float(1.0))).into_model_op());
    }),
    ("entry_conflict", |p| {
        p.a(put(p, "z", kind(p, "Boolean", leaf(LeafOp::Enable))).into_model_op());
        p.to_b();
        p.a(put(p, "k", kind(p, "Number", inc(Scalar::float(2.0)))).into_model_op());
        p.b(put(p, "k", kind(p, "String", chr(0, 'v'))).into_model_op());
    }),
];

fn drawing(p: &Play, feature: &str, inner: InstanceOp) -> ModelOp {
    p.root("Drawing", feature, inner)
}

pub const SHAPES: [Scenario; 2] = [
    ("empty", |_| {}),
    ("edits", |p| {
        for (pos, ch) in "R&D <\"x\">".chars().enumerate() {
            p.a(drawing(p, "title", set(chr(pos, ch))));
        }
        p.a(drawing(
            p,
            "color",
            set(leaf(LeafOp::Write(p.literal("Color", "green")))),
        ));
        p.a(drawing(p, "scale", set(inc(Scalar::float(1.5)))));
        p.a(drawing(
            p,
            "type",
            InstanceOp::insert(0, p.on("Square", "side", set(inc(Scalar::float(2.5))))),
        ));
        p.a(drawing(
            p,
            "type",
            InstanceOp::at(0, p.on("Square", "self", set(inc(Scalar::Int(3))))),
        ));
        p.a(drawing(
            p,
            "type",
            InstanceOp::at(
                0,
                p.on(
                    "Square",
                    "notes",
                    InstanceOp::insert(0, p.on("Note", "body", set(chr(0, 'n')))),
                ),
            ),
        ));
        p.a(drawing(
            p,
            "type",
            InstanceOp::insert(1, p.on("ShapeKind", "match", set(chr(0, 'm')))),
        ));
        p.a(drawing(
            p,
            "type",
            InstanceOp::insert(2, p.on("Circle", "radius", set(inc(Scalar::float(9.0))))),
        ));
        p.a(drawing(p, "type", InstanceOp::delete(2)));
        p.a(drawing(
            p,
            "type",
            InstanceOp::insert(0, p.on("Circle", "radius", set(inc(Scalar::float(1.25))))),
        ));
        p.a(drawing(
            p,
            "ownedLayers",
            InstanceOp::insert(0, p.on("Layer", "depth", set(inc(Scalar::Int(7))))),
        ));
        p.a(drawing(
            p,
            "ownedLayers",
            InstanceOp::at(
                0,
                p.on(
                    "Layer",
                    "shapes",
                    InstanceOp::insert(0, p.on("Circle", "radius", set(inc(Scalar::float(0.5))))),
                ),
            ),
        ));
        for (key, ch) in [("b", 'B'), ("a", 'A'), ("c", 'C')] {
            p.a(drawing(
                p,
                "labels",
                InstanceOp::entry(text(key), chr(0, ch)),
            ));
        }
        p.a(drawing(
            p,
            "layersByName",
            InstanceOp::entry(
                text("top"),
                p.on("Layer", "depth", set(inc(Scalar::Int(1)))),
            ),
        ));
        let layer = p.identified(0)["ownedLayers"][0]["__id"]
            .as_str()
            .expect("the owned layer's identity")
            .to_string();
        p.a(drawing(p, "activeLayer", leaf(LeafOp::Link(layer))));
    }),
];

/// `Root.main`, then `inner` on the BehaviorTree there.
fn main_(p: &Play, feature: &str, inner: InstanceOp) -> ModelOp {
    p.root("Root", "main", p.on("BehaviorTree", feature, inner))
}

/// `main.child`, a Sequence, then `inner` on it.
fn sequence(p: &Play, feature: &str, inner: InstanceOp) -> ModelOp {
    main_(p, "child", p.on("Sequence", feature, inner))
}

pub const BT: [Scenario; 3] = [
    ("empty", |_| {}),
    ("edits", |p| {
        p.a(main_(p, "ID", chr(0, 'm')));
        p.a(sequence(p, "name", set(chr(0, 's'))));
        p.a(sequence(
            p,
            "children",
            InstanceOp::insert(0, p.on("OpenDoor", "ID", chr(0, 'o'))),
        ));
        p.a(sequence(
            p,
            "children",
            InstanceOp::insert(
                1,
                p.on("Inverter", "child", p.on("IsDoorOpen", "ID", chr(0, 'c'))),
            ),
        ));
        p.a(sequence(
            p,
            "children",
            InstanceOp::at(
                0,
                p.on(
                    "OpenDoor",
                    "outflowports",
                    InstanceOp::insert(0, p.is("OutFlowPort", InstanceOp::New)),
                ),
            ),
        ));
        p.a(main_(
            p,
            "blackboard",
            p.on(
                "Blackboard",
                "entries",
                InstanceOp::insert(0, p.on("BlackboardEntry", "key", chr(0, 'k'))),
            ),
        ));
        p.a(main_(
            p,
            "blackboard",
            p.on(
                "Blackboard",
                "entries",
                InstanceOp::at(0, p.on("BlackboardEntry", "value", chr(0, 'v'))),
            ),
        ));
        p.a(p.root(
            "Root",
            "behaviortrees",
            InstanceOp::insert(0, p.on("BehaviorTree", "ID", chr(0, 't'))),
        ));
        let entry = p.identified(0)["main"]["blackboard"]["entries"][0]["__id"]
            .as_str()
            .expect("the entry's identity")
            .to_string();
        p.a(sequence(
            p,
            "children",
            InstanceOp::at(
                0,
                p.on(
                    "OpenDoor",
                    "outflowports",
                    InstanceOp::at(0, p.on("OutFlowPort", "entry", leaf(LeafOp::Link(entry)))),
                ),
            ),
        ));
    }),
    ("conflict", |p| {
        p.a(sequence(p, "name", set(chr(0, 's'))));
        p.b(main_(p, "child", p.on("OpenDoor", "ID", chr(0, 'o'))));
    }),
];

fn foo(p: &Play, feature: &str, inner: InstanceOp) -> ModelOp {
    p.root("Foo", feature, inner)
}

pub const KITCHEN: [Scenario; 2] = [
    ("empty", |_| {}),
    ("edits", |p| {
        for (pos, ch) in "a<b".chars().enumerate() {
            p.a(foo(p, "myString", set(chr(pos, ch))));
        }
        p.a(foo(p, "myInt", set(inc(Scalar::Int(-3)))));
        p.a(foo(p, "myBoolean", set(leaf(LeafOp::Enable))));
        p.a(foo(
            p,
            "myChar",
            set(leaf(LeafOp::Write(Scalar::Char('z')))),
        ));
        p.a(foo(p, "myLong", set(inc(Scalar::Int(5_000_000_000)))));
        p.a(foo(
            p,
            "myFloat",
            set(inc(Scalar::float(f64::from(0.1f32)))),
        ));
        p.a(foo(p, "myDouble", set(inc(Scalar::float(0.1)))));
        p.a(foo(p, "myByte", set(inc(Scalar::Int(-1)))));
        p.a(foo(p, "myShort", set(inc(Scalar::Int(2)))));
        p.a(foo(
            p,
            "bounds0inf",
            leaf(LeafOp::Insert {
                pos: 0,
                value: Scalar::Int(5),
            }),
        ));
        p.a(foo(
            p,
            "bounds0inf",
            leaf(LeafOp::Insert {
                pos: 0,
                value: Scalar::Int(4),
            }),
        ));
        p.a(foo(p, "bounds11", inc(Scalar::Int(1))));
        p.a(foo(
            p,
            "simpleList",
            InstanceOp::insert(0, leaf(LeafOp::Enable)),
        ));
        p.a(foo(
            p,
            "simpleList",
            InstanceOp::insert(1, leaf(LeafOp::Enable)),
        ));
        p.a(foo(
            p,
            "uniqueList",
            leaf(LeafOp::Insert {
                pos: 0,
                value: Scalar::Int(7),
            }),
        ));
        p.a(foo(p, "bag", leaf(LeafOp::Add(Scalar::Int(3)))));
        p.a(foo(p, "bag", leaf(LeafOp::Add(Scalar::Int(3)))));
        p.a(foo(p, "bag", leaf(LeafOp::Add(Scalar::Int(-2)))));
        p.a(foo(p, "set", leaf(LeafOp::Add(Scalar::Int(9)))));
        p.a(foo(p, "set", leaf(LeafOp::Add(Scalar::Int(10)))));
    }),
];

fn class(p: &Play, feature: &str, inner: InstanceOp) -> ModelOp {
    p.root("Class", feature, inner)
}

pub const CLASSDIAGRAM: [Scenario; 3] = [
    ("empty", |_| {}),
    ("edits", |p| {
        p.a(class(p, "name", set(chr(0, 'C'))));
        p.a(class(
            p,
            "qualifiedName",
            set(leaf(LeafOp::Write(text("p.C")))),
        ));
        p.a(class(p, "author", set(leaf(LeafOp::Write(text("ann"))))));
        p.a(class(p, "stereotype", set(leaf(LeafOp::Write(text("s"))))));
        p.a(class(p, "layer", set(leaf(LeafOp::Write(text("L1"))))));
        p.a(class(p, "isAbstract", set(leaf(LeafOp::Enable))));
        p.a(class(
            p,
            "visibility",
            set(leaf(LeafOp::Write(p.literal("Visibility", "Private")))),
        ));
        p.a(class(p, "tags", leaf(LeafOp::Add(text("t2")))));
        p.a(class(p, "tags", leaf(LeafOp::Add(text("t1")))));
        p.a(class(p, "invariants", leaf(LeafOp::Add(text("i")))));
    }),
    ("apart", |p| {
        p.a(class(p, "name", set(chr(0, 'C'))));
        p.to_b();
        p.a(class(
            p,
            "visibility",
            set(leaf(LeafOp::Write(p.literal("Visibility", "Private")))),
        ));
        p.a(class(p, "tags", leaf(LeafOp::Add(text("b")))));
        p.b(class(
            p,
            "visibility",
            set(leaf(LeafOp::Write(p.literal("Visibility", "Protected")))),
        ));
        p.b(class(p, "tags", leaf(LeafOp::Add(text("a")))));
    }),
];

/// Every model and its scenarios.
pub const MODELS: [(&str, &[Scenario]); 5] = [
    ("json", &JSON),
    ("shapes", &SHAPES),
    ("bt", &BT),
    ("kitchen", &KITCHEN),
    ("classdiagram", &CLASSDIAGRAM),
];
