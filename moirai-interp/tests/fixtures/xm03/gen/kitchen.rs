// XM.03 sequences for kitchen_sink.ecore, generated side (see common.rs). Foo only
// (the interpreter's model holds one root object): each Ecore builtin type, the
// bounds, the nested list of flags, the ordered set, the bag and the set.
// Float increments are dyadic, so a sum does not depend on the order of the
// additions; small integers stay inside i8. The ordered set takes even values on
// replica a and odd ones on b, so no value is inserted twice concurrently.

use moirai_crdt::bag::aw_bag::AWBag as BagUpdate;
use moirai_crdt::counter::resettable_counter::Counter::{Dec, Inc, Reset};
use moirai_crdt::flag::ew_flag::EWFlag as FlagUpdate;
use moirai_crdt::list::eg_walker::List as ListUpdate;
use moirai_crdt::list::nested_list::NestedList as Seq;
use moirai_crdt::option::Optional::Set;
use moirai_crdt::register::mv_register::MVRegister::Write;
use moirai_crdt::set::aw_set::AWSet as SetUpdate;
use kitchen_crdt::classifiers::*;
use kitchen_crdt::package::{Test as Op, TestLog as Log, TestValue as Value};
use kitchen_crdt::read_as_ecore::ReadAsEcore;

const MODEL: &str = "kitchen";

fn values(el: Option<&El>, attr: &str) -> Vec<i64> {
    el.and_then(|e| e.attr(attr)).map(|v| v.split_whitespace().map(|x| x.parse().expect("an integer")).collect()).unwrap_or_default()
}

fn foo(op: Foo, feature: &str, inner: String) -> (Op, String) {
    (Op::Foo(op), on("Foo", feature, inner))
}

/// A small counter step: (inc?, amount).
fn small(rng: &mut Rng) -> (bool, i64) {
    (rng.chance(70), rng.below(2) as i64 + 1)
}

/// An i16 list edit on a list of n values: insert or delete.
fn list16(rng: &mut Rng, n: usize, v: i16) -> (ListUpdate<i16>, String) {
    if n > 0 && rng.chance(30) {
        let pos = rng.below(n);
        (ListUpdate::Delete { pos }, delchr(pos))
    } else {
        let pos = rng.below(n + 1);
        (ListUpdate::Insert { content: v, pos }, insert(pos, s_int(i64::from(v))))
    }
}

fn step(p: &Play, rng: &mut Rng, seat: usize) -> (Op, String) {
    let doc = p.doc(seat);
    let f = doc.all("test:Foo").first().copied();
    let (op, i) = match rng.below(18) {
        0 => {
            let (t, ti) = text_edit(rng, chars(f, "myString"), true);
            foo(Foo::MyString(Set(t)), "myString", set(ti))
        }
        1 => {
            let (up, v) = small(rng);
            if rng.chance(10) {
                foo(Foo::MyInt(Set(Reset)), "myInt", set(bare("reset")))
            } else if up {
                foo(Foo::MyInt(Set(Inc(v as i32))), "myInt", set(leaf("inc", s_int(v))))
            } else {
                foo(Foo::MyInt(Set(Dec(v as i32))), "myInt", set(leaf("dec", s_int(v))))
            }
        }
        2 => {
            if rng.chance(60) {
                foo(Foo::MyBoolean(Set(FlagUpdate::Enable)), "myBoolean", set(bare("enable")))
            } else {
                foo(Foo::MyBoolean(Set(FlagUpdate::Disable)), "myBoolean", set(bare("disable")))
            }
        }
        3 => {
            let c = rng.ch();
            foo(Foo::MyChar(Set(Write(c))), "myChar", set(leaf("write", s_char(c))))
        }
        4 => {
            let v = *rng.pick(&[1i64, -2, 5_000_000_000]);
            foo(Foo::MyLong(Set(Inc(v))), "myLong", set(leaf("inc", s_int(v))))
        }
        5 => {
            let v = *rng.pick(&[0.5f32, 1.25, -0.25, 2.5]);
            foo(Foo::MyFloat(Set(Inc(v))), "myFloat", set(leaf("inc", s_float(f64::from(v)))))
        }
        6 => {
            let v = *rng.pick(&[0.5f64, 1.25, -0.25, 2.5]);
            foo(Foo::MyDouble(Set(Inc(v))), "myDouble", set(leaf("inc", s_float(v))))
        }
        7 => {
            let (up, v) = small(rng);
            if up {
                foo(Foo::MyByte(Set(Inc(v as i8))), "myByte", set(leaf("inc", s_int(v))))
            } else {
                foo(Foo::MyByte(Set(Dec(v as i8))), "myByte", set(leaf("dec", s_int(v))))
            }
        }
        8 => {
            let (_, v) = small(rng);
            foo(Foo::MyShort(Set(Inc(v as i16))), "myShort", set(leaf("inc", s_int(v))))
        }
        9 | 10 => {
            let (name, attr) = *rng.pick(&[("bounds0inf", "bounds0inf"), ("bounds1inf", "bounds1inf"), ("boundsninf", "boundsninf"), ("boundsnm", "boundsnm")]);
            let n = values(f, attr).len();
            let v = rng.below(20) as i16 - 5;
            let (op, li) = list16(rng, n, v);
            let op = match name {
                "bounds0inf" => Foo::Bounds0inf(op),
                "bounds1inf" => Foo::Bounds1inf(op),
                "boundsninf" => Foo::Boundsninf(op),
                _ => Foo::Boundsnm(op),
            };
            foo(op, name, li)
        }
        11 => {
            let (_, v) = small(rng);
            foo(Foo::Bounds01(Set(Inc(v as i16))), "bounds01", set(leaf("inc", s_int(v))))
        }
        12 => {
            let (_, v) = small(rng);
            foo(Foo::Bounds11(Inc(v as i16)), "bounds11", leaf("inc", s_int(v)))
        }
        13 => {
            // simpleList: flags, each child enabled (a disabled child holds the default).
            let n = values_bool(f);
            if deletes() && n > 0 && rng.chance(30) {
                let pos = rng.below(n);
                foo(Foo::SimpleList(Seq::Delete { pos }), "simpleList", del(pos))
            } else if n > 0 && rng.chance(30) {
                let pos = rng.below(n);
                foo(Foo::SimpleList(Seq::Update { pos, op: FlagUpdate::Enable }), "simpleList", at(pos, bare("enable")))
            } else {
                let pos = rng.below(n + 1);
                foo(Foo::SimpleList(Seq::Insert { pos, op: FlagUpdate::Enable }), "simpleList", ins(pos, bare("enable")))
            }
        }
        14 => {
            let present = values(f, "uniqueList");
            let start = rng.below(60) as i64;
            let fresh = (0..60i64).map(|k| 2 * ((start + k) % 60) + seat as i64).find(|v| !present.contains(v)).expect("a value not in the ordered set");
            let (op, li) = list16(rng, present.len(), fresh as i16);
            foo(Foo::UniqueList(op), "uniqueList", li)
        }
        15 => {
            let present = values(f, "bag");
            if !present.is_empty() && rng.chance(30) {
                let v = *rng.pick(&present);
                foo(Foo::Bag(BagUpdate::Remove(v as i16)), "bag", leaf("remove", s_int(v)))
            } else {
                let v = rng.below(6) as i64 - 2;
                foo(Foo::Bag(BagUpdate::Add(v as i16)), "bag", leaf("add", s_int(v)))
            }
        }
        _ => {
            let present = values(f, "set");
            if !present.is_empty() && rng.chance(30) {
                let v = *rng.pick(&present);
                foo(Foo::Set(SetUpdate::Remove(v as i16)), "set", leaf("remove", s_int(v)))
            } else {
                let v = rng.below(6) as i64 + 8;
                foo(Foo::Set(SetUpdate::Add(v as i16)), "set", leaf("add", s_int(v)))
            }
        }
    };
    (op, i)
}

fn values_bool(el: Option<&El>) -> usize {
    el.and_then(|e| e.attr("simpleList")).map_or(0, |v| v.split_whitespace().count())
}

fn fixed(_: &mut Play) {
    panic!("kitchen has no fixed sequence");
}

include!("common.rs");
