// XM.03 sequences for json.ecore, generated side (see common.rs). The root is a
// union (String, Number, Boolean, Array, Object); arrays and objects nest to depth
// three. A value inside an array never holds the default (Moirai v0.8.2's nested
// list hides such a child): numbers only grow by positive dyadic steps, booleans
// are only enabled, texts inside lists only grow, a list keeps one item at least;
// items are deleted in "seq" sequences only (common.rs, deletes()).
// No object key is removed (XM.02 (b)).

use moirai_crdt::counter::resettable_counter::Counter::Inc;
use moirai_crdt::flag::ew_flag::EWFlag as FlagUpdate;
use moirai_crdt::list::nested_list::NestedList as Seq;
use moirai_crdt::map::uw_map::UWMap as MapUpdate;
use json_crdt::classifiers::JsonKind;
use json_crdt::package::{Json as Op, JsonLog as Log, JsonValue as Value};
use json_crdt::read_as_ecore::ReadAsEcore;

const MODEL: &str = "json";
const KINDS: [&str; 5] = ["String", "Number", "Boolean", "Array", "Object"];

/// An edit of the value at one slot; el is one element written there (a conflict
/// writes several), depth 0 the root, nested true inside an array.
fn kind_op(rng: &mut Rng, el: Option<&El>, depth: usize, nested: bool) -> (JsonKind, String) {
    let kinds: &[&str] = if depth >= 3 { &KINDS[..3] } else { &KINDS };
    let cls = match el {
        Some(e) if rng.chance(85) => e.class().to_string(),
        _ => rng.pick(kinds).to_string(),
    };
    let el = el.filter(|e| e.class() == cls);
    match cls.as_str() {
        "String" => {
            let (t, ti) = text_edit(rng, chars(el, "value"), !nested);
            (JsonKind::String(t), on("String", "value", ti))
        }
        "Number" => {
            let v = *rng.pick(&[0.5f64, 1.25, 2.5]);
            (JsonKind::Number(Inc(v)), on("Number", "value", leaf("inc", s_float(v))))
        }
        "Boolean" => (JsonKind::Boolean(FlagUpdate::Enable), on("Boolean", "value", bare("enable"))),
        "Array" => {
            let items = el.map(|e| e.all("items")).unwrap_or_default();
            let n = items.len();
            if n > 0 && rng.chance(45) {
                let pos = rng.below(n);
                let (op, i) = kind_op(rng, Some(items[pos]), depth + 1, true);
                (JsonKind::Array(Seq::Update { pos, op: Box::new(op) }), on("Array", "items", at(pos, i)))
            } else if deletes() && n > 1 && rng.chance(40) {
                let pos = rng.below(n);
                (JsonKind::Array(Seq::Delete { pos }), on("Array", "items", del(pos)))
            } else {
                let pos = rng.below(n + 1);
                let (op, i) = kind_op(rng, None, depth + 1, true);
                (JsonKind::Array(Seq::Insert { pos, op: Box::new(op) }), on("Array", "items", ins(pos, i)))
            }
        }
        _ => {
            let k = *rng.pick(&["k", "name", "a b", "<&>", "z"]);
            let value = el
                .and_then(|e| e.all("entry").into_iter().find(|x| x.attr("key") == Some(k)))
                .and_then(|x| {
                    let values = x.all("value");
                    if values.is_empty() { None } else { Some(values[rng.below(values.len())]) }
                });
            let (op, i) = kind_op(rng, value, depth + 1, nested);
            (JsonKind::Object(MapUpdate::Update(k.to_string(), Box::new(op))), on("Object", "entry", key(s_text(k), i)))
        }
    }
}

fn step(p: &Play, rng: &mut Rng, seat: usize) -> (Op, String) {
    let doc = p.doc(seat);
    let root = if doc.kids.is_empty() { None } else { Some(&doc.kids[rng.below(doc.kids.len())]) };
    let (op, i) = kind_op(rng, root, 0, false);
    (Op::JsonKind(op), i)
}

fn fixed(_: &mut Play) {
    panic!("json has no fixed sequence");
}

include!("common.rs");
