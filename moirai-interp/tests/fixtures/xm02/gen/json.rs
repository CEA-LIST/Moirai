// XM.02 golden scenarios for json.ecore, generated side. The same scenarios,
// in the interpreter's operations, are in ../../../xm02_read_xmi.rs.

use moirai_crdt::counter::resettable_counter::Counter::Inc;
use moirai_crdt::flag::ew_flag::EWFlag as FlagUpdate;
use moirai_crdt::list::eg_walker::List as ListUpdate;
use moirai_crdt::list::nested_list::NestedList as Seq;
use moirai_crdt::map::uw_map::UWMap as MapUpdate;
use json_crdt::classifiers::JsonKind;
use json_crdt::package::{Json as Op, JsonLog as Log, JsonValue as Value};
use json_crdt::read_as_ecore::ReadAsEcore;

fn root(kind: JsonKind) -> Op {
    Op::JsonKind(kind)
}

fn text(s: &str) -> Vec<JsonKind> {
    s.chars()
        .enumerate()
        .map(|(pos, c)| JsonKind::String(ListUpdate::Insert { content: c, pos }))
        .collect()
}

fn put(key: &str, value: JsonKind) -> JsonKind {
    JsonKind::Object(MapUpdate::Update(key.to_string(), Box::new(value)))
}

/// The empty model: no root value.
fn empty(_: &mut Play) {}

/// One document on `a`: an object whose entries are put in the order
/// name, n, ok, list, o: a string with characters XML escapes, a number, a
/// boolean, a list of a string and a number, a nested object holding a
/// boolean. No entry is removed: Moirai v0.8.2 serves a removed key with a
/// default value where this workspace's Moirai drops it (ST.10), a difference
/// of model state, not of the XMI.
fn edits(p: &mut Play) {
    for op in text("Ann & <Bo>") {
        p.a(root(put("name", op)));
    }
    p.a(root(put("n", JsonKind::Number(Inc(2.5)))));
    p.a(root(put("ok", JsonKind::Boolean(FlagUpdate::Enable))));
    p.a(root(put("list", JsonKind::Array(Seq::Insert { pos: 0, op: Box::new(JsonKind::Number(Inc(1.0))) }))));
    p.a(root(put("list", JsonKind::Array(Seq::Insert { pos: 0, op: Box::new(text("s").remove(0)) }))));
    p.a(root(put("o", put("k", JsonKind::Boolean(FlagUpdate::Enable)))));
}

/// `a` makes the root a String while `b` concurrently makes it a Number:
/// the root holds both, written in the union's variant rank.
fn root_conflict(p: &mut Play) {
    p.a(root(text("x").remove(0)));
    p.b(root(JsonKind::Number(Inc(1.0))));
}

/// The root is an object with `z` (seen by both); then `a` puts `k` as a
/// Number while `b` concurrently puts `k` as a String: the entry's value
/// holds both, written in the union's variant rank.
fn entry_conflict(p: &mut Play) {
    p.a(root(put("z", JsonKind::Boolean(FlagUpdate::Enable))));
    p.to_b();
    p.a(root(put("k", JsonKind::Number(Inc(2.0)))));
    p.b(root(put("k", text("v").remove(0))));
}

const SCENARIOS: [(&str, fn(&mut Play)); 4] = [
    ("empty", empty),
    ("edits", edits),
    ("root_conflict", root_conflict),
    ("entry_conflict", entry_conflict),
];

include!("common.rs");
